import { CfnOutput, CfnResource, Duration, RemovalPolicy } from "aws-cdk-lib";
import * as ec2 from "aws-cdk-lib/aws-ec2";
import * as iam from "aws-cdk-lib/aws-iam";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as logs from "aws-cdk-lib/aws-logs";
import * as s3 from "aws-cdk-lib/aws-s3";
import * as secretsmanager from "aws-cdk-lib/aws-secretsmanager";
import * as cdk from "aws-cdk-lib/core";
import type { Construct } from "constructs";

// ── Kafka & S3 Files constants ──────────────────────────────────────────────
const SMALL_PREFIX = "small/";
const LARGE_PREFIX = "large/";
// EFS cache import threshold: files BELOW these sizes are lazy-loaded into
// EFS high-performance storage and served with sub-millisecond latency.
// Files at or above the threshold are read directly from S3 on each access.
const SMALL_CACHE_BYTES = 128 * 1024; // 128 KB  → cached in EFS

export class AmazonS3FilesAndLambdaStack extends cdk.Stack {
	constructor(scope: Construct, id: string, props?: cdk.StackProps) {
		super(scope, id, props);

		// ── Context ──────────────────────────────────────────────────────────────
		const vpcName: string =
			this.node.tryGetContext("vpcName") ?? "YOUR_VPC_NAME";
		// ARN of Secrets Manager secret holding Confluent Cloud API key (format:
		// arn:aws:secretsmanager:REGION:ACCOUNT_ID:secret:YOUR_SECRET_NAME).
		const confluentSecretArn: string =
			this.node.tryGetContext("confluentSecretArn") ??
			"arn:aws:secretsmanager:REGION:ACCOUNT_ID:secret:YOUR_SECRET_NAME";
		// Confluent Cloud bootstrap server (e.g. pkc-xxx.region.confluent.cloud:9092).
		const kafkaBootstrapServer: string =
			this.node.tryGetContext("kafkaBootstrapServer") ?? "YOUR_BOOTSTRAP:9092";
		// Kafka topic to consume from (without the .replay suffix). The producer script
		const kafkaTopic: string =
			this.node.tryGetContext("kafkaTopic") ?? "s3files.demo";

		// ── VPC (looked up by name) ───────────────────────────────────────────────
		const vpc = ec2.Vpc.fromLookup(this, "Vpc", { vpcName });

		// Prefer private-with-egress subnets; fall back to isolated or public ones.
		const privateSubnets = vpc.selectSubnets({
			subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
			onePerAz: true,
		});
		// Limit to 2 AZs for demo simplicity.
		const mountSubnets = privateSubnets.subnets.slice(0, 2);

		// ── S3 Events Bucket ──────────────────────────────────────────────────────
		const eventsBucket = new s3.Bucket(this, "EventsBucket", {
			encryption: s3.BucketEncryption.S3_MANAGED,
			blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
			versioned: true, // S3 Files requires versioning
			removalPolicy: RemovalPolicy.DESTROY,
			autoDeleteObjects: true,
			lifecycleRules: [
				// Keep events for 90 days; old batched events are cheap on S3.
				{ expiration: Duration.days(90) },
			],
		});

		// ── S3 Files Service Role ─────────────────────────────────────────────────
		// S3 Files assumes this role to read/write the bucket.
		// The service principal is "elasticfilesystem.amazonaws.com" (S3 Files is
		// built on EFS — IAM rejects "s3files.amazonaws.com" as unknown).
		// The trust policy uses BOTH aws:SourceAccount and aws:SourceArn (wildcard)
		// conditions; omitting aws:SourceArn causes "Access denied to assume role".
		const s3FilesServiceRole = new iam.Role(this, "S3FilesServiceRole", {
			assumedBy: new iam.ServicePrincipal("elasticfilesystem.amazonaws.com", {
				conditions: {
					StringEquals: { "aws:SourceAccount": this.account },
					ArnLike: {
						"aws:SourceArn": `arn:aws:s3files:${this.region}:${this.account}:file-system/*`,
					},
				},
			}),
			description: "Allows S3 Files service to access the events bucket",
		});
		s3FilesServiceRole.addToPrincipalPolicy(
			new iam.PolicyStatement({
				actions: ["s3:*"],
				resources: [eventsBucket.bucketArn, `${eventsBucket.bucketArn}/*`],
			}),
		);

		// ── Security Groups ───────────────────────────────────────────────────────
		// Mount-target SG: accepts NFS (2049) from Lambda SG only.
		const mountTargetSg = new ec2.SecurityGroup(this, "MountTargetSg", {
			vpc,
			description: "S3 Files mount target NFS endpoint",
			allowAllOutbound: false,
		});

		// Lambda SG: outbound unrestricted (needs Confluent Cloud, Secrets Manager).
		const lambdaSg = new ec2.SecurityGroup(this, "LambdaSg", {
			vpc,
			description: "Lambda functions for S3 Files demo",
			allowAllOutbound: true,
		});

		mountTargetSg.addIngressRule(
			lambdaSg,
			ec2.Port.tcp(2049),
			"NFS from Lambda",
		);

		// ── S3 Files FileSystem ───────────────────────────────────────────────────
		// CDK L2 constructs don't exist yet (issue #37568) but CloudFormation
		// supports the resource types natively — the linter shows red squiggles,
		// but CFN executes them correctly.
		const s3FilesFs = new CfnResource(this, "S3FilesFileSystem", {
			type: "AWS::S3Files::FileSystem",
			properties: {
				Bucket: eventsBucket.bucketArn,
				RoleArn: s3FilesServiceRole.roleArn,
				AcceptBucketWarning: true,
			},
		});

		// FileSystemId attribute — used wherever the API needs the bare ID.
		const fileSystemId = s3FilesFs.getAtt("FileSystemId").toString();

		// ── S3 Files Mount Targets (one per AZ) ──────────────────────────────────
		// CFN waits for each mount target to become available before proceeding.
		const mountTargets = mountSubnets.map((subnet, i) => {
			const mt = new CfnResource(this, `S3FilesMountTarget${i}`, {
				type: "AWS::S3Files::MountTarget",
				properties: {
					FileSystemId: fileSystemId,
					SubnetId: subnet.subnetId,
					SecurityGroups: [mountTargetSg.securityGroupId],
				},
			});
			mt.addDependency(s3FilesFs);
			return mt;
		});

		// ── S3 Files Access Point ─────────────────────────────────────────────────
		// Controls POSIX identity for Lambda. UID/GID 1000 matches Lambda's runtime
		// user; CreationPermissions auto-creates /events with the right ownership.
		const s3FilesAccessPoint = new CfnResource(this, "S3FilesAccessPoint", {
			type: "AWS::S3Files::AccessPoint",
			properties: {
				FileSystemId: fileSystemId,
				PosixUser: { Uid: "1000", Gid: "1000" },
				RootDirectory: {
					Path: "/events",
					CreationPermissions: {
						OwnerUid: "1000",
						OwnerGid: "1000",
						Permissions: "755",
					},
				},
			},
		});
		s3FilesAccessPoint.addDependency(s3FilesFs);

		// ── Confluent Cloud credentials ───────────────────────────────────────────
		// const confluentSecret = secretsmanager.Secret.fromSecretCompleteArn(
		const confluentSecret = secretsmanager.Secret.fromSecretPartialArn(
			this,
			"ConfluentSecret",
			confluentSecretArn,
		);

		// ── Lambda helpers ────────────────────────────────────────────────────────
		// Both functions share the same bundling config, VPC placement, and
		// FileSystemConfigs override pattern (CDK's FileSystem L2 is EFS-only;
		// S3 Files access points need an escape-hatch property override).

		const bundle = (dir: string) =>
			lambda.Code.fromAsset(dir, {
				bundling: {
					image: lambda.Runtime.PYTHON_3_12.bundlingImage,
					command: [
						"bash",
						"-c",
						"pip install -r /asset-input/requirements.txt -t /asset-output --quiet && cp -r /asset-input/. /asset-output",
					],
				},
			});

		const attachS3FilesMount = (fn: lambda.Function, write: boolean): void => {
			// FileSystemConfigs — property override because the L2 expects EFS ARNs.
			const cfnFn = fn.node.defaultChild as lambda.CfnFunction;
			cfnFn.addPropertyOverride("FileSystemConfigs", [
				{
					Arn: s3FilesAccessPoint.getAtt("AccessPointArn"),
					LocalMountPath: "/mnt/events",
				},
			]);
			// Lambda must not start until mount targets are available.
			for (const mt of mountTargets) cfnFn.addDependency(mt);

			// IAM: s3files actions on the filesystem ARN.
			const actions = ["s3files:ClientMount", "s3files:ClientRootAccess"];
			if (write) actions.push("s3files:ClientWrite");
			fn.addToRolePolicy(
				new iam.PolicyStatement({
					actions,
					resources: [
						`arn:aws:s3files:${this.region}:${this.account}:file-system/*`,
					],
				}),
			);

			// Secret access + KMS decrypt (secret may use a CMK).
			confluentSecret.grantRead(fn);
			fn.addToRolePolicy(
				new iam.PolicyStatement({
					actions: ["kms:Decrypt", "kms:DescribeKey"],
					resources: ["*"],
				}),
			);
			// CloudWatch metrics for write/read latency benchmarking.
			fn.addToRolePolicy(
				new iam.PolicyStatement({
					actions: ["cloudwatch:PutMetricData"],
					resources: ["*"],
					conditions: {
						StringEquals: { "cloudwatch:namespace": "S3FilesDemo" },
					},
				}),
			);
		};

		const commonEnv = {
			CONFLUENT_SECRET_ARN: confluentSecretArn,
			MOUNT_PATH: "/mnt/events",
		};

		// ── Consumer Lambda ───────────────────────────────────────────────────────
		// Invoked by ESM (BASIC_AUTH / SASL_PLAIN). The Lambda service polls
		// Confluent Cloud and delivers batches of up to 100 records. Concurrency
		// scales with the number of active partitions — no reservedConcurrentExecutions.
		const consumerFn = new lambda.Function(this, "ConsumerFn", {
			runtime: lambda.Runtime.PYTHON_3_12,
			handler: "handler.handler",
			code: bundle("./lambda/consumer"),
			vpc,
			vpcSubnets: { subnets: mountSubnets },
			securityGroups: [lambdaSg],
			timeout: Duration.minutes(5),
			logGroup: new logs.LogGroup(this, "ConsumerLogGroup", {
				retention: logs.RetentionDays.ONE_WEEK,
				removalPolicy: RemovalPolicy.DESTROY,
			}),
			environment: {
				MOUNT_PATH: "/mnt/events",
				SMALL_PREFIX: SMALL_PREFIX,
				LARGE_PREFIX: LARGE_PREFIX,
				SMALL_SIZE_THRESHOLD: String(SMALL_CACHE_BYTES),
				CW_NAMESPACE: "S3FilesDemo",
			},
		});
		attachS3FilesMount(consumerFn, true);

		// ESM: Lambda service polls Confluent Cloud with SASL/PLAIN (BASIC_AUTH).
		new lambda.EventSourceMapping(this, "LambdaConsumer", {
			target: consumerFn,
			kafkaBootstrapServers: [kafkaBootstrapServer],
			kafkaConsumerGroupId: "sts-dev-cloudx-s3files-demo-group",
			kafkaTopic: kafkaTopic,
			batchSize: 100,
			startingPosition: lambda.StartingPosition.LATEST,
			logLevel: lambda.EventSourceMappingLogLevel.INFO,
			provisionedPollerConfig: {
				pollerGroupName: "S3FilesConsumerGroup",
				minimumPollers: 1,
				maximumPollers: 5,
			},
			sourceAccessConfigurations: [
				{
					type: lambda.SourceAccessConfigurationType.BASIC_AUTH,
					uri: confluentSecret.secretArn,
				},
			],
		});

		// ── Replayer Lambda ───────────────────────────────────────────────────────
		// Invoked on-demand. Walks /mnt/events/<source_prefix>, reads each event
		// file via open(), and re-publishes to the replay Kafka topic.
		// Run twice against the same prefix to observe cold vs warm EFS read latency.
		//
		// Invoke with:
		//   aws lambda invoke --function-name <ReplayerFnArn> \
		//     --payload '{"source_prefix":"small/2026/04/12/","dry_run":false}' \
		//     response.json
		const replayerFn = new lambda.Function(this, "ReplayerFn", {
			runtime: lambda.Runtime.PYTHON_3_12,
			handler: "handler.handler",
			code: bundle("./lambda/replayer"),
			vpc,
			vpcSubnets: { subnets: mountSubnets },
			securityGroups: [lambdaSg],
			timeout: Duration.minutes(15),
			logGroup: new logs.LogGroup(this, "ReplayerLogGroup", {
				retention: logs.RetentionDays.ONE_WEEK,
				removalPolicy: RemovalPolicy.DESTROY,
			}),
			environment: {
				...commonEnv,
				REPLAY_TOPIC: `${kafkaTopic}.replay`,
				CW_NAMESPACE: "S3FilesDemo",
			},
		});
		attachS3FilesMount(replayerFn, false);

		// ── Outputs ───────────────────────────────────────────────────────────────
		new CfnOutput(this, "EventsBucketName", {
			value: eventsBucket.bucketName,
			description: "S3 bucket backing the S3 Files filesystem",
		});
		new CfnOutput(this, "S3FilesFileSystemId", {
			value: s3FilesFs.ref,
			description: "S3 Files filesystem ID",
		});
		new CfnOutput(this, "ConsumerFnArn", {
			value: consumerFn.functionArn,
			description:
				"Consumer Lambda — triggered by ESM (BASIC_AUTH) on Confluent Kafka",
		});
		new CfnOutput(this, "ReplayerFnArn", {
			value: replayerFn.functionArn,
			description:
				'Replayer Lambda — invoke with {"source_prefix":"small/","dry_run":false}',
		});
		new CfnOutput(this, "LambdaSecurityGroupId", {
			value: lambdaSg.securityGroupId,
			description: "Security group attached to both Lambda functions",
		});
		new CfnOutput(this, "MountSubnetId", {
			value: mountSubnets[0]?.subnetId ?? "",
			description: "Subnet used by Lambda and mount targets",
		});
		new CfnOutput(this, "confluentSecretArn", {
			value: confluentSecret.secretArn,
			description:
				"ARN of Secrets Manager secret holding Confluent Cloud API key",
		});
	}
}

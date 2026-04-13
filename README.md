# Amazon S3 Files + Confluent Kafka demo

> Write Kafka events to Amazon S3 using nothing but `open()` and `write_bytes()` — no SDK, just POSIX file I/O via an NFS mount.

A CDK TypeScript demo that connects **Confluent Cloud Kafka** to **Amazon S3 Files** as an event store, and highlights the EFS cache performance difference between small (< 128 KB) and large (< 2 MB) files.

---

## Architecture

```
Confluent Cloud Kafka
    │  topic: <your-topic>
    │
    ▼  (Lambda ESM · BASIC_AUTH · batch 100)
┌────────────────────────────────┐
│  ConsumerFn  (Lambda)          │
│  Runtime: Python 3.12          │
│  Timeout: 5 min                │
│  Mount: /mnt/events  (NFS)     │
└────────────────────────────────┘
    │  Path.write_bytes()  — no SDK
    ▼
/mnt/events/
  ├─ small/YYYY/MM/DD/HH/evt-<hex>.json   (< 128 KB → EFS cached)
  └─ large/YYYY/MM/DD/HH/evt-<hex>.json   (< 2 MB  → EFS cached)
    ▲
    │ NFS over TCP 2049
┌────────────────────────────────────────────────────────┐
│  AWS::S3Files::FileSystem                              │
│    Mount targets × 2  (one per AZ, private subnets)   │
│    Access point  /events  (UID/GID 1000, mode 755)     │
│    Backing store: S3 bucket (versioned)                │
└────────────────────────────────────────────────────────┘
    │  transparent sync  (S3FilesServiceRole)
    ▼
  s3://<events-bucket>/small/…  and  s3://<events-bucket>/large/…

    ↕  aws lambda invoke
┌────────────────────────────────┐
│  ReplayerFn  (Lambda)          │
│  Timeout: 15 min               │
│  Mount: /mnt/events  (NFS)     │
│  Returns: avg_read_ms per class│
└────────────────────────────────┘
    │  confluent-kafka Producer
    └──────────────────────────▶  Confluent Cloud (replay topic)
```

---

## Key files

| Path | Purpose |
|---|---|
| `lib/amazon-s3-files-and-lambda-stack.ts` | Full CDK stack (TypeScript) |
| `lambda/consumer/handler.py` | ESM-triggered consumer — routes records to S3 Files NFS mount |
| `lambda/replayer/handler.py` | On-demand replayer — reads NFS mount, publishes to replay topic |
| `scripts/produce-demo-events.py` | Synthetic event producer (1 000 small + 1 000 large) |
| `scripts/mount-and-benchmark.sh` | EC2 NFS mount + cold/warm read benchmark |

---

## Prerequisites

- AWS CDK v2 (`npm i -g aws-cdk`)
- Docker (for Lambda asset bundling)
- A Confluent Cloud cluster with an API key
- An existing VPC with private-with-egress subnets

---

## Deploying

### 1. Create the Secrets Manager secret

The secret must contain these fields (both `api_key`/`api_secret` **and** `username`/`password` — ESM BASIC_AUTH uses the latter):

```json
{
  "endpoint":   "pkc-xxxxx.region.confluent.cloud:9092",
  "api_key":    "YOUR_CONFLUENT_API_KEY",
  "api_secret": "YOUR_CONFLUENT_API_SECRET",
  "username":   "YOUR_CONFLUENT_API_KEY",
  "password":   "YOUR_CONFLUENT_API_SECRET"
}
```

The `username`/`password` aliases are consumed by Lambda ESM's `BASIC_AUTH` (SASL/PLAIN) mechanism. The `api_key`/`api_secret` keys are read by the replayer Lambda at runtime via boto3.

### 2. Deploy the stack

```bash
npm install
npx cdk bootstrap   # once per account/region

npx cdk deploy \
  --context vpcName=<your-vpc-name> \
  --context confluentSecretArn=arn:aws:secretsmanager:REGION:ACCOUNT:secret:YOUR_SECRET \
  --context kafkaBootstrapServer=pkc-xxxxx.region.confluent.cloud:9092
```

### 3. Apply sync rules (post-deploy)

`ImportDataRules` are not a CloudFormation property — apply them via CLI after the stack is up:

```bash
FS_ID=$(aws cloudformation describe-stacks \
  --stack-name AmazonS3FilesAndLambdaStack \
  --query "Stacks[0].Outputs[?OutputKey=='S3FilesFileSystemId'].OutputValue" \
  --output text)

aws s3files put-synchronization-configuration \
  --file-system-id "${FS_ID}" \
  --import-data-rules '[
    {"prefix":"small/","trigger":"ON_FILE_ACCESS","sizeLessThan":131072},
    {"prefix":"large/","trigger":"ON_FILE_ACCESS","sizeLessThan":2097152}
  ]' \
  --expiration-data-rules '[{"daysAfterLastAccess":30}]'
```

---

## Running the demo

### Produce synthetic events

```bash
export BOOTSTRAP_SERVERS=pkc-xxxxx.region.confluent.cloud:9092
export API_KEY=<your-api-key>
export API_SECRET=<your-api-secret>

uv run ./scripts/produce-demo-events.py
# → 1 000 small (~4 KB) + 1 000 large (~920 KB) events published
```

### Watch events arrive in S3

```bash
aws s3 ls s3://<EventsBucketName>/small/ --recursive | head -20
aws s3 ls s3://<EventsBucketName>/large/ --recursive | head -20
```

### Run the cold/warm read experiment

Invoke the replayer twice against the same prefix. The first call fetches from S3 (cold); the second is served from the EFS SSD cache (warm):

```bash
REPLAYER_ARN=$(aws cloudformation describe-stacks \
  --stack-name AmazonS3FilesAndLambdaStack \
  --query "Stacks[0].Outputs[?OutputKey=='ReplayerFnArn'].OutputValue" \
  --output text)

# Cold read
aws lambda invoke --function-name "${REPLAYER_ARN}" \
  --cli-binary-format raw-in-base64-out \
  --payload '{"source_prefix":"small/2026/04/13/","dry_run":true}' \
  /tmp/cold.json && jq '{avg_small:.avg_read_ms_small, avg_large:.avg_read_ms_large}' /tmp/cold.json

# Warm read
aws lambda invoke --function-name "${REPLAYER_ARN}" \
  --cli-binary-format raw-in-base64-out \
  --payload '{"source_prefix":"small/2026/04/13/","dry_run":true}' \
  /tmp/warm.json && jq '{avg_small:.avg_read_ms_small, avg_large:.avg_read_ms_large}' /tmp/warm.json
```

**Expected results:**

| Run | small avg | large avg |
|-----|-----------|-----------|
| Cold (first) | ~90 ms | ~190 ms |
| Warm (second) | ~1 ms | ~5 ms |

---

## CloudWatch metrics

Both Lambda functions publish to the `S3FilesDemo` namespace, dimension `SizeClass=small|large`:

| Metric | Source | What it measures |
|---|---|---|
| `WriteLatencyMs` | ConsumerFn | NFS write time per `write_bytes()` call |
| `FilesWritten` | ConsumerFn | Files written per invocation |
| `ReadLatencyMs` | ReplayerFn | NFS read time per `read_bytes()` call |
| `FilesRead` | ReplayerFn | Files read per invocation |

All latency metrics use `StatisticValues` (SampleCount/Sum/Min/Max), enabling p50/p99 alarms in CloudWatch.

---

## EFS cache — how it works

| Prefix | `sizeLessThan` | Behaviour |
|---|---|---|
| `small/` | 128 KB | Files < 128 KB cached in EFS SSD on first NFS access |
| `large/` | 2 MB | Files < 2 MB cached in EFS SSD on first NFS access |

Files at or above the threshold bypass the cache and are read directly from S3 each time. Cached data expires after 30 days of inactivity; the authoritative copy always remains in S3.

---

## CDK commands

```bash
npm run build    # compile TypeScript
npm run test     # run Jest tests
npx cdk synth    # emit CloudFormation template
npx cdk diff     # compare with deployed stack
npx cdk deploy   # deploy / update stack
npx cdk destroy  # tear down all resources

# To run cdk command you'd need to provide a context

npm run cdk deploy -- \
  -c vpcName=... \
  -c confluentSecretArn=... \
  -c kafkaBootstrapServer=...
```

#!/usr/bin/env node
import * as cdk from "aws-cdk-lib/core";
import { AmazonS3FilesAndLambdaStack } from "../lib/amazon-s3-files-and-lambda-stack";

const app = new cdk.App();
new AmazonS3FilesAndLambdaStack(app, "AmazonS3FilesAndLambdaStack", {
	// Account + region are required so CDK can perform VPC context lookups.
	env: {
		account: process.env.CDK_DEFAULT_ACCOUNT,
		region: process.env.CDK_DEFAULT_REGION,
	},
});

# Kafka to S3 Streaming Glue Job (CloudFormation)

A CloudFormation (SAM) template that deploys an AWS Glue streaming job. The job reads a Kafka topic from inside a VPC and writes each micro-batch to S3 as parquet, partitioned by ingest date or hour.

## Repository layout

```
buildspec.yml                                   CodeBuild spec: fetches the deployer and runs the deployment
templates/kafka-to-s3-template.yml              The CloudFormation template
parameters/parameters_template.json             Stack parameters (placeholders)
deploy_configs/deployment_config.json           Which accounts/regions/templates to deploy
glue/script/kafka-to-s3/kafka-to-s3-streaming-job.py   The Glue job script
scripts/pre-deploy.sh, scripts/post-deploy.sh   Hook scripts (currently empty stubs)
```

## How it works

```
 Kafka brokers (VPC)                      AWS Glue streaming job                      S3
 ┌────────────────┐   Glue connection    ┌────────────────────────────┐   write    ┌──────────────────────────┐
 │ topic (JSON)   │ ───────────────────▶ │ forEachBatch every N secs  │ ─────────▶ │ <target bucket>/<table>/ │
 └────────────────┘  subnet + SG         │  - skip empty batches      │            │  ingest_year=YYYY/...    │
                                         │  - optional Relationalize  │            └──────────────────────────┘
        Secrets Manager ◀──── reads ──── │  - write parquet           │            checkpoint, stage and log buckets
        (security settings)              └────────────────────────────┘
```

1. The job opens a Spark Structured Streaming source on the topic through a Glue Kafka connection.
2. Every `BatchWindowSize` seconds it gets a micro-batch and skips it if empty.
3. If `RelationlizeJSONFlag` is `true`, nested JSON is flattened into several tables, each written to its own folder.
4. Data is written to S3 under a Hive-style date or hour path.
5. Progress is kept in a checkpoint, so a restarted job resumes where it stopped.

## Resources created

The template uses the `AWS::Serverless-2016-10-31` transform, which is why `CAPABILITY_AUTO_EXPAND` is required. It also names the IAM role, which is why `CAPABILITY_NAMED_IAM` is required.

| Logical ID | Type | Notes |
|---|---|---|
| `KafkaSecret` | Secrets Manager secret | A **new** secret named `KafkaCredsSecretName`, holding `username`, `password`, `sasl_mechanism`, `sasl_config_class` and `security_protocol` as JSON. Do not give the name of an existing secret. |
| `GlueJobExecRole` | IAM role | Trusts `glue.amazonaws.com`, with the permissions boundary `PermissionBoundaryName` and an inline policy (see below). |
| `GlueKafkaConnection` | Glue connection (`KAFKA`) | Sets the bootstrap servers and SSL flag, and places the connection in the given subnet, AZ and security group. |
| `GlueKafkaS3Job` | Glue job (`gluestreaming`) | Glue 3.0, `G.1X` workers, auto-scaling on, `MaxRetries: 0`, `MaxConcurrentRuns: 1`. `GlueMaxWorkers` is the maximum number of workers. |

**Role permissions:**
- Glue: `glue:*` on all resources.
- KMS: encrypt, decrypt and key lookup on all keys.
- S3: list and read/write/delete on the target, script, log and checkpoint buckets.
- Secrets Manager: read on the Kafka secret.
- CloudWatch Logs: write to `/aws-glue/*`.
- EC2/VPC: network interface and lookup actions.

**Outputs** (each exported as `<stack name>-<output>`): `kafkaSecretArn`, `GlueKafkaArn` (the connection name), `GlueIAMExecarn` and `GlueIAMName`.

**Script location:** the job runs `s3://<GlueJobScriptBucket>/<ApplicationName>/glue/script/kafka-to-s3/kafka-to-s3-streaming-job.py`. The template does not upload the script. It must already be in that bucket, under the application name.

## Parameters

All values are strings in the parameter file. Replace every `<PLACEHOLDER>` first.

| Parameter | Default | Allowed values / notes |
|---|---|---|
| `ApplicationName` | none (required) | Prefix for the script path. Not in the sample parameter file; the pipeline probably supplies it (see Known issues). |
| `EnvironmentType` | `dev` | `sandbox`, `dev`, `test`, `prod`. Passed to the job as `environment`. |
| `PermissionBoundaryName` | an internal default boundary | Name of an existing IAM policy, in the same account. |
| `KafkaBroker` | empty | Comma-separated `host:port` bootstrap servers. |
| `KafkaTopicName` | empty | Topic to consume. |
| `KafkaAuthMethod` | **`SASL`** | `no_auth` or `SASL`. The default is SASL, so set `no_auth` explicitly for an open cluster. |
| `KafkaSASLMechanism` | `None` | `None`, `PLAIN`, `SCRAM-SHA-512` |
| `KafkaSASLConfigClass` | `None` | `None`, the `PlainLoginModule` class, or the `ScramLoginModule` class |
| `KafkaSecurityProtocol` | `None` | `None`, `SSL`, `SASL_SSL` (`SASL_PLAINTEXT` is not allowed) |
| `KafkaUsername`, `KafkaPassword` | empty | `NoEcho`. They are written into the new secret, so keep real values out of files. |
| `KafkaMessageFormat` | `json` | Only `json` is allowed. |
| `KafkaCredsSecretName`, `KafkaSecretDescription` | empty | Name and description of the secret created by the stack. |
| `GlueKafkaConnectionName` | `glue-kafka-connection` | Name of the Glue connection. |
| `KafkaSubnetID`, `GlueConnectionAZ`, `KafkaSecurityGroupID` | empty | Typed parameters, validated by CloudFormation. The AZ must match the subnet. |
| `KafkaSSLEnabled` | `false` | `true` or `false`. Sets `KAFKA_SSL_ENABLED` on the connection. |
| `GlueExecutionRoleName`, `GlueExecutionPolicyName` | `kafka-to-s3-glue-job-exec-role` and `...-policy` | Names of the role and its inline policy. |
| `GlueJobName` | `kafka-to-s3-streaming-job` | Also part of the checkpoint and stage paths. |
| `GlueJobScriptBucket` | empty | Bucket holding the job script. |
| `GlueJobLogBucket` | empty | Spark UI logs and the temp dir. |
| `GlueJobCheckpointBucket` | empty | Streaming checkpoint. |
| `GlueJobStageBucket` | empty | Relationalize staging. **The role policy does not cover this bucket** (see Known issues). |
| `DataTargetBucket` | empty | Where output is written. |
| `GlueMaxWorkers` | `2` | 2 to 100. |
| `StreamStartingOffset` | `latest` | `earliest` or `latest`. Only used when there is no checkpoint. |
| `BatchWindowSize` | `100` | Seconds per micro-batch. |
| `SchemaInference` | `true` | `true` or `false`. |
| `RelationlizeJSONFlag` | **`true`** | `true` or `false`. The key keeps this spelling. |
| `JSONRootTableName` | `root_table` | Output folder (root table). Template says not to keep the default. |
| `TargetDataFormat` | `parquet` | Only `parquet` is allowed. |
| `TargetDataPartition` | `hour` | `day` or `hour`. |

## Output and working paths

| Purpose | Path |
|---|---|
| Output | `s3://<DataTargetBucket>/<table>/ingest_year=YYYY/ingest_month=MM/ingest_day=DD[/ingest_hour=HH]/` |
| Checkpoint | `s3://<GlueJobCheckpointBucket>/glue/checkpoint/<job name>/` |
| Relationalize stage | `s3://<GlueJobStageBucket>/glue/stage/<job name>/` |
| Spark UI logs | `s3://<GlueJobLogBucket>/glue/<job name>/spark-ui/` |
| Temp dir | `s3://<GlueJobLogBucket>/glue/<job name>/temp/` |

`<table>` is `JSONRootTableName`, or one folder per flattened table when relationalizing. Partitions use the time the batch is written, not the time inside the messages.

## Deploying

`buildspec.yml` drives deployment in CodeBuild:
1. It installs `boto3` and `cfn-nag`. The cfn-nag scan step is commented out.
2. It downloads `target_deployer.zip` from the CI/CD artifact bucket (named in the buildspec) and unzips it.
3. It runs the deployer's `deploy.py` with `--env $DEPLOY_ENV`, `--app_name $REPOSITORY_NAME`, `--cicd_bucket` and the optional `--s3_bucket_stack_name`.

`DEPLOY_ENV` and `REPOSITORY_NAME` must be set on the CodeBuild project. `TARGET_ARTIFACT_BUCKET_STACK_NAME` is optional.

`deploy_configs/deployment_config.json` says what to deploy:
- Action `deploy`, with `CAPABILITY_IAM`, `CAPABILITY_NAMED_IAM` and `CAPABILITY_AUTO_EXPAND`.
- **Dev:** one account, `us-east-1`.
- **Test:** not configured. It needs an account, a region and a parameter file.
- **Prod:** not configured, and the template has no prod section.
- The pre-deploy and post-deploy hooks are empty.

To deploy by hand instead, you need a flat key/value parameter list, not the `{"Parameters": {...}}` wrapper the pipeline file uses:

```bash
aws cloudformation deploy \
  --template-file templates/kafka-to-s3-template.yml \
  --stack-name kafka-to-s3-dev \
  --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM CAPABILITY_AUTO_EXPAND \
  --parameter-overrides ApplicationName=<app> KafkaTopicName=<topic> ...
```

## Prerequisites

- A network path from the subnet and security group to the Kafka brokers and to S3 (for example through a VPC endpoint).
- The target, checkpoint, log, script and stage buckets exist.
- The job script uploaded to `<script bucket>/<ApplicationName>/glue/script/kafka-to-s3/`.
- The permissions boundary policy exists in the target account.
- A CloudFormation deployer role in the target account that the pipeline can assume.

## Operations

- **Streaming:** the job runs until stopped. It has no retries (`MaxRetries: 0`) and allows one concurrent run, so a failure leaves it stopped until someone restarts it.
- **Restarts:** the job resumes from the checkpoint. `StreamStartingOffset` only applies when there is none.
- **Reprocessing:** stop the job, delete `glue/checkpoint/<job name>/` in the checkpoint bucket, set the offset to `earliest` and restart.
- **Renaming the job:** this changes the checkpoint path, so the job starts fresh. With `latest`, messages from the gap are skipped.
- **Logs:** continuous CloudWatch logging is on, and Spark UI logs go to the log bucket. Errors include the batch ID.
- **Secret lifecycle:** the stack creates the secret, so deleting the stack deletes it. Secrets Manager keeps a deleted secret for a recovery window, which can block recreating the same name right away.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Stack fails: parameter has no value | `ApplicationName` was not supplied. |
| Stack fails creating the secret | A secret with that name already exists, or was deleted recently. |
| Stack fails on the role | The permissions boundary policy does not exist in the account. |
| Job fails at startup reading the secret | The secret is missing or unreadable. The job reads it even with `no_auth`. |
| `Not a valid authentication method` | `KafkaAuthMethod` is not `no_auth` or `SASL`, or the SASL mechanism is not `PLAIN` or `SCRAM-SHA-512`. |
| Cannot connect to brokers | Check subnet/SG routing, the broker list, and that the AZ matches the subnet. |
| Relationalize fails with access denied | The stage bucket is not covered by the role policy. |
| No files in S3 | No traffic on the topic, or the role cannot write to the target. Empty batches are skipped. |

## Known issues in the repo

1. **Names in `deployment_config.json` do not match the files.** It refers to `kafka-to-s3.yaml` and `kafka-to-s3-parameter.json`. The repo has `templates/kafka-to-s3-template.yml` and `parameters/parameters_template.json`. The deployer may map names for you, so check.
2. **`ApplicationName` is required but missing from the sample parameters.** The buildspec passes `--app_name`, so the deployer likely supplies it. Confirm.
3. **The stage bucket is not in the role policy.** Only the target, script, log and checkpoint buckets are. It works now only because the stage and script buckets are the same bucket.
4. **The role policy is broad.** It has `glue:*`, KMS and EC2 actions on `*`. The permissions boundary is what limits it.
5. **Some template defaults are easy to get wrong:** auth defaults to `SASL`, relationalize defaults to `true`, and `root_table` is a default the template itself says not to keep.
6. **Small typos:** "Executtion" in a section label and "sanxbox" in the environment error message.

## Security notes

- Plaintext Kafka (port 9092, no auth) is only acceptable on a private network. Use SASL with TLS otherwise.
- Never put real credentials in the parameter file. Pass them at deploy time. They end up in the Secrets Manager secret.
- The sample files here are sanitized. Account IDs, IPs, subnet and security group IDs, bucket names and the topic name are placeholders. Keep real values out of version control.

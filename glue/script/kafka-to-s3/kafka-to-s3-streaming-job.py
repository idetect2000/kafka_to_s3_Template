"""
Kafka -> S3 streaming AWS Glue job.

Overview
--------
Reads a Kafka topic through a Glue Kafka connection using Spark Structured
Streaming and writes each micro-batch to S3 (parquet/json/etc.), partitioned by
the *processing* date (and optionally hour) of the batch.

Flow
----
    main()
      -> get_connection_options()   build Kafka reader options
           -> get_kafka_configs()   auth options (reads Secrets Manager)
                -> get_secret()
      -> create_data_frame.from_options(kafka)   streaming DataFrame
      -> forEachBatch(processBatch)              every <window> seconds
           -> processBatch()                     skip empty batches,
                                                 optionally Relationalize
                -> sink_data_s3()                write to S3

Job arguments (all required, resolved by getResolvedOptions)
------------------------------------------------------------
    JOB_NAME                      Glue-provided job name; used in checkpoint/stage paths
    environment                   Environment label (dev/prod...); currently only read, not used
    region_name                   AWS region for the Secrets Manager client
    kafka_topic_name              Topic to consume
    kafka_message_format          Payload format, e.g. "json" (used as Glue "classification")
    stream_starting_offset        "latest" or "earliest"; only applies when no checkpoint exists
    relationlize_json_flag        "true" to flatten nested JSON into multiple tables
    json_root_table_name          Name of the root table / output folder
    target_data_location          Base S3 location for output (include the s3:// prefix)
    target_data_format            Output format for the S3 writer, e.g. "parquet"
    batch_window_size_secs        Micro-batch interval in seconds
    schema_inference              "true"/"false"; let Glue infer the schema
    data_type                     Glue "typeOfData" option for the Kafka source
    checkpoint_location           Base S3 location for the streaming checkpoint
    stage_location                Base S3 location for Relationalize staging files
    target_data_partition         "day" or anything else (= hour); output partition depth
    kafka_glue_connection_name    Name of the Glue connection to Kafka
    kafka_credential_secret_name  Secrets Manager secret with Kafka security settings
    kafka_authentication_method   "no_auth" or "SASL"

Output layout
-------------
    <target_data_location>/<table folder>/ingest_year=YYYY/ingest_month=MM/ingest_day=DD[/ingest_hour=HH]/

    Table folder is, in order of precedence:
      1. the Relationalize frame name (sanitized), when relationalizing
      2. json_root_table_name
      3. JOB_NAME

Known behaviours worth knowing
------------------------------
* Partitions use the wall-clock time the batch is *written* (job's local time,
  typically UTC on Glue), not the event time inside the messages.
* The checkpoint path contains JOB_NAME. Renaming the job, or deleting the
  checkpoint, restarts reading from `stream_starting_offset`.
* The Secrets Manager secret is read on every run, even for "no_auth", so it
  must exist and contain a JSON object.
* job.commit() is only reached if the streaming query ends; for a normal
  long-running stream it will not be reached until the job is stopped.
"""
import sys
import boto3
import base64
import json
import re
from botocore.exceptions import ClientError
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col
from pyspark.sql import DataFrame, Row
import datetime
from awsglue import DynamicFrame  # NOTE: duplicate of the import above; harmless

# --- Glue / Spark bootstrap ---------------------------------------------------
sc = SparkContext()
glueContext = GlueContext(sc)

# Parse the job arguments passed by Glue (--key value). Missing ones raise an
# error at startup, so every name below must be supplied by the job definition.
args = getResolvedOptions(sys.argv, [
                                        "JOB_NAME",
                                        "environment",
                                        "region_name",
                                        "kafka_topic_name",
                                        "kafka_message_format",
                                        "stream_starting_offset",
                                        "relationlize_json_flag",
                                        "json_root_table_name",
                                        "target_data_location",
                                        "target_data_format",
                                        "batch_window_size_secs",
                                        "schema_inference",
                                        "data_type",
                                        "checkpoint_location",
                                        "stage_location",
                                        "target_data_partition",
                                        "kafka_glue_connection_name",
                                        "kafka_credential_secret_name",
                                        "kafka_authentication_method"
                                    ]
                        )
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)  # registers the job and its args (enables bookmarks etc.)
logger = glueContext.get_logger()  # logs go to the job's CloudWatch log group


def get_secret(secret_name, region_name):
    """
    Retrieve a secret from AWS Secrets Manager.

    Args:
        secret_name: Name or ARN of the secret.
        region_name: Region the secret lives in.

    Returns:
        dict parsed from SecretString when the secret is text, otherwise the
        base64-decoded bytes of SecretBinary.

    Raises:
        ClientError: for the listed Secrets Manager error codes (decryption
        failure, internal error, bad parameter/request, secret not found).

    Caveat: any *other* ClientError code is logged and then swallowed, so the
    function returns None and callers will fail later (e.g. on `.get`).
    """
    session = boto3.session.Session()
    client = session.client(
                            service_name='secretsmanager',
                            region_name=region_name
                           )
    try:
        get_secret_value_response = client.get_secret_value(SecretId=secret_name)
    except ClientError as ce:
        # Log first (note: logged at info level), then re-raise known error codes.
        logger.info(f"Error whilte getting kafka secrets: {str(ce)}")
        if ce.response['Error']['Code'] == 'DecryptionFailureException':
            raise ce
        elif ce.response['Error']['Code'] == 'InternalServiceErrorException':
            raise ce
        elif ce.response['Error']['Code'] == 'InvalidParameterException':
            raise ce
        elif ce.response['Error']['Code'] == 'InvalidRequestException':
            raise ce
        elif ce.response['Error']['Code'] == 'ResourceNotFoundException':
            raise ce
    else:
        # Secrets are stored either as a string (usually JSON) or as binary.
        if 'SecretString' in get_secret_value_response:
            return json.loads(get_secret_value_response['SecretString'])
        else:
            return base64.b64decode(get_secret_value_response['SecretBinary'])


def get_connection_options():
    """
    Build the options dict used to open the Kafka stream.

    Combines the fixed defaults below with the authentication-specific options
    from get_kafka_configs(). On key collisions, the auth options win.

    Returns:
        dict suitable for `connection_options` of create_data_frame.from_options.

    Raises:
        Exception: wraps any underlying error with context.
    """

    try:
        logger.info("####### Getting Connection Options for Kafka #######")
        default_options = {
                            # Glue connection holding broker list, VPC subnet and security group
                            "connectionName": args['kafka_glue_connection_name'],
                            # Payload format of the messages, e.g. "json"
                            "classification": args['kafka_message_format'].lower(),
                            # "latest"/"earliest"; ignored once a checkpoint exists
                            "startingOffsets": args['stream_starting_offset'],
                            "topicName": args['kafka_topic_name'],
                            # "true" lets Glue infer the schema from the data
                            "inferSchema": args['schema_inference'],
                            "typeOfData": args['data_type'],
                          }
        glue_connection_options = {**default_options, **get_kafka_configs()}
        return glue_connection_options

    except Exception as excep:
        error_msg = f"Error while trying to get kafka configurations: {str(excep)}"
        raise Exception(error_msg)


def get_kafka_configs():
    """
    Return Kafka client options for the selected authentication method.

    Reads the Secrets Manager secret named by `kafka_credential_secret_name`.
    Expected secret keys (JSON): security_protocol, sasl_mechanism,
    sasl_config_class, username, password.

    Behaviour by `kafka_authentication_method`:
        "no_auth"  -> {} plus `kafka.security.protocol` if the secret's
                      security_protocol is anything other than "None".
        "SASL"     -> requires sasl_mechanism PLAIN or SCRAM-SHA-512; builds
                      kafka.sasl.mechanism, kafka.security.protocol and a JAAS
                      config string from the secret's username/password.
        otherwise  -> raises "Not a valid authentication method...".

    Returns:
        dict of Kafka options to merge into the connection options.
    """
    try:
        logger.info("####### Retriving Kafka Configs #######")
        auth_method = args.get('kafka_authentication_method', 'no_auth')
        # Always fetched, even for no_auth (the secret must therefore exist).
        credentials = get_secret(args['kafka_credential_secret_name'],
                                 args['region_name'])
        kafka_options = None
        if auth_method == 'no_auth':
            kafka_options = {}

            # Only set a protocol if the secret asks for one.
            if credentials.get("security_protocol", "None").lower() != 'none':
                kafka_options["kafka.security.protocol"] = credentials.get("security_protocol", None)

        elif auth_method == 'SASL' and credentials.get("sasl_mechanism", None) in ('PLAIN', 'SCRAM-SHA-512'):
            username = credentials.get("username", None)
            password = credentials.get("password", None)
            kafka_sasl_config_class = credentials.get("sasl_config_class", None)
            # JAAS login string, e.g.
            # org.apache.kafka.common.security.scram.ScramLoginModule required username="..." password="...";
            kafka_sasl_config = f'{kafka_sasl_config_class} required username="{username}" password="{password}";'

            kafka_options = {
                                "kafka.sasl.mechanism": credentials.get("sasl_mechanism", None),
                                "kafka.security.protocol": credentials.get("security_protocol", None),
                                "kafka.sasl.jaas.config": kafka_sasl_config
                            }
        else:
            # Unknown method, or SASL with an unsupported/missing mechanism.
            error_msg = "Not a valid authentication method currently supported"
            raise Exception(error_msg)

        return kafka_options
    except Exception as excep:
        error_msg = f"Error while trying to get kafka configurations: {str(excep)}"
        raise Exception(error_msg)


def sink_data_s3(dydataframe, frame_name=None):
    """
    Write one DynamicFrame to S3.

    Args:
        dydataframe: Glue DynamicFrame to write.
        frame_name: Optional table name (from Relationalize). When given, it is
            sanitized (non-alphanumerics -> "_") and used as the output folder.

    Output path:
        <target_data_location>/<folder>/ingest_year=YYYY/ingest_month=MM/ingest_day=DD[/ingest_hour=HH]/

    Folder selection: frame_name, else json_root_table_name, else JOB_NAME.
    Partition depth: day if target_data_partition == "day", otherwise hour.
    The partition is derived from the time of the write (not message time) and
    is baked into the path; Glue's own `partitionKeys` is left empty.
    """
    try:
        logger.info("####### Writing data to target location #######")
        target_data_location = args['target_data_location']
        target_data_format = args['target_data_format']
        # Processing-time partitioning (wall-clock time of this batch write).
        now = datetime.datetime.now()
        year = now.year
        month = now.month
        day = now.day
        hour = now.hour
        partition = None
        target_path = None

        # Hive-style partition folders, zero-padded.
        if args['target_data_partition'] == 'day':
            partition = f"ingest_year={year:04}/ingest_month={month:02}/ingest_day={day:02}"
        else:
            partition = f"ingest_year={year:04}/ingest_month={month:02}/ingest_day={day:02}/ingest_hour={hour:02}"

        if frame_name:
            # Relationalized output: one folder per flattened table.
            target_path = (f"{target_data_location}/{re.sub('[^A-Za-z0-9]+','_',frame_name)}/{partition}/")
        elif args['json_root_table_name'] and not frame_name:
            # Single-table output named after the configured root table.
            target_path = (f"{target_data_location}/{args['json_root_table_name']}/{partition}/")
        else:
            # Fallback when no table name is configured.
            target_path = (f"{target_data_location}/{args['JOB_NAME']}/{partition}/")

        logger.info(f"####### target path: {target_path} #######")
        # The returned sink object is unused; the write happens as a side effect.
        S3bucket_sink = glueContext.write_dynamic_frame.from_options(
                                                                        frame=dydataframe,
                                                                        connection_type="s3",
                                                                        format=target_data_format,
                                                                        connection_options={"path": target_path, "partitionKeys": []},
                                                                        transformation_ctx="S3bucket_sink",
                                                                    )
    except Exception as excep:
        error_msg = f"Error while trying to write data to target location: {str(excep)}"
        raise Exception(error_msg)


def processBatch(df_raw_data, batchId):
    """
    Process one micro-batch; called by forEachBatch on every window.

    Args:
        df_raw_data: Spark DataFrame with the records of this batch.
        batchId: Monotonic id of the batch, used for logging.

    Steps:
        1. Skip the batch if it has no records (note: `count()` triggers a
           Spark action, i.e. an extra pass over the batch).
        2. Convert the DataFrame to a DynamicFrame.
        3. If relationlize_json_flag == "true", flatten nested JSON with
           Relationalize into a collection of frames (root table plus one per
           nested array), staging intermediate files under
           <stage_location>/stage/<JOB_NAME>, and write each frame separately.
           Otherwise write the whole batch to a single location.

    Any exception is re-raised with the batch id, which fails the batch (and,
    by default, the streaming query).
    """
    try:
        logger.info(f"####### Processing the micro-batch - {str(batchId)} #######")
        if df_raw_data.count() > 0:

            # Scratch space Relationalize needs for its intermediate output.
            stage_location = f"{args['stage_location']}/stage/{args['JOB_NAME']}"
            root_table_name = args['json_root_table_name']

            dyframe_raw_data = DynamicFrame.fromDF(df_raw_data,
                                                glueContext,
                                                "from_data_frame")

            if args['relationlize_json_flag'] == 'true':
                logger.info(f"args['relationlize_json_flag']: {args['relationlize_json_flag']}")
                logger.info(f"####### Relationlizing the micro-batch #######")
                # Returns a DynamicFrameCollection keyed by table name.
                data_collections_frame = Relationalize.apply(frame=dyframe_raw_data,
                                                            staging_path=stage_location,
                                                            name=root_table_name,
                                                            transformation_ctx="data_collections_frame")

                for frame_name in data_collections_frame.keys():
                    frame = data_collections_frame.select(frame_name)
                    frame.toDF().printSchema()  # debug: schema goes to the driver logs
                    sink_data_s3(frame, frame_name)
            else:
                    sink_data_s3(dyframe_raw_data)
        else:
            logger.info(f"No records found to write in this batch - {str(batchId)}.")

    except Exception as excep:
        error_msg = f"Error while trying to process the batch - {str(batchId)}: {str(excep)}"
        raise Exception(error_msg)


def main():
    """
    Entry point: open the Kafka stream and process it in micro-batches.

    * The checkpoint (Kafka offsets + streaming state) lives at
      <checkpoint_location>/checkpoint/<JOB_NAME>, so a restarted job resumes
      where it stopped.
    * `windowSize` is the micro-batch interval, e.g. "100 seconds".
    * forEachBatch blocks while the stream runs; job.commit() runs only after
      the stream stops.
    """
    logger.info("####### Streaming Job is Starting #######")
    environment = args['environment']  # currently unused
    checkpoint_location = f"{args['checkpoint_location']}/checkpoint/{args['JOB_NAME']}"
    window_size_in_secs = f"{args['batch_window_size_secs']} seconds"

    # Streaming DataFrame backed by the Kafka topic.
    df_raw_data = glueContext.create_data_frame.from_options(
        connection_type="kafka",
        connection_options=get_connection_options(),
        transformation_ctx="df_raw_data",
    )
    logger.info("####### Dynamic Frame with Kafka Connection has been created #######")
    # Invoke processBatch once per window; resume from the checkpoint on restart.
    glueContext.forEachBatch(
        frame=df_raw_data,
        batch_function=processBatch,
        options={
            "windowSize": window_size_in_secs,
            "checkpointLocation": checkpoint_location,
        },
    )

    job.commit()


if __name__ == "__main__":
    main()

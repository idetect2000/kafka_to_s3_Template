########################################################################################
# Copyright 2021 Amazon.com, Inc. or its affiliates. All Rights Reserved.              #
#                                                                                      #
# Permission is hereby granted, free of charge, to any person obtaining a copy of this #
# software and associated documentation files (the "Software"), to deal in the Software#
# without restriction, including without limitation the rights to use, copy, modify,   #
# merge, publish, distribute, sublicense, and/or sell copies of the Software, and to   #
# permit persons to whom the Software is furnished to do so.                           #
#                                                                                      #
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED,  #
# INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A        #
# PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT   #
# HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION    #
# OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE       #
# SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.                               #
########################################################################################

"""
This is Glue Job to stream the data from a Kafka Topic to S3 bucket
in micro batches.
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
from awsglue import DynamicFrame

sc = SparkContext()
glueContext = GlueContext(sc)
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
job.init(args["JOB_NAME"], args)
logger = glueContext.get_logger()


def get_secret(secret_name, region_name):
    """
    This function retrieves kafka secrets from AWS Secrets
    """
    session = boto3.session.Session()
    client = session.client(
                            service_name='secretsmanager',
                            region_name=region_name
                           )
    try:
        get_secret_value_response = client.get_secret_value(SecretId=secret_name)
    except ClientError as ce:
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
        if 'SecretString' in get_secret_value_response:
            return json.loads(get_secret_value_response['SecretString'])
        else:
            return base64.b64decode(get_secret_value_response['SecretBinary'])


def get_connection_options():
    """
    This function returns the Glue Connection Options to connect
    with Kafka Topic.
    """

    try:
        logger.info("####### Getting Connection Options for Kafka #######")
        default_options = {
                            "connectionName": args['kafka_glue_connection_name'],
                            "classification": args['kafka_message_format'].lower(),
                            "startingOffsets": args['stream_starting_offset'],
                            "topicName": args['kafka_topic_name'],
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
    This method returns the kafka configurations based on user 
    selected kafka authentication mechanism.
    """
    try:
        logger.info("####### Retriving Kafka Configs #######")
        auth_method = args.get('kafka_authentication_method', 'no_auth')
        credentials = get_secret(args['kafka_credential_secret_name'], 
                                 args['region_name'])
        kafka_options = None
        if auth_method == 'no_auth':
            kafka_options = {}

            if credentials.get("security_protocol", "None").lower() != 'none':
                kafka_options["kafka.security.protocol"] = credentials.get("security_protocol", None)
            
        elif auth_method == 'SASL' and credentials.get("sasl_mechanism", None) in ('PLAIN', 'SCRAM-SHA-512'):
            username = credentials.get("username", None)
            password = credentials.get("password", None)
            kafka_sasl_config_class = credentials.get("sasl_config_class", None)
            kafka_sasl_config = f'{kafka_sasl_config_class} required username="{username}" password="{password}";'

            kafka_options = {
                                "kafka.sasl.mechanism": credentials.get("sasl_mechanism", None),
                                "kafka.security.protocol": credentials.get("security_protocol", None),
                                "kafka.sasl.jaas.config": kafka_sasl_config
                            }
        else:
            error_msg = "Not a valid authentication method currently supported"
            raise Exception(error_msg)
        
        return kafka_options
    except Exception as excep:
        error_msg = f"Error while trying to get kafka configurations: {str(excep)}"
        raise Exception(error_msg)


def sink_data_s3(dydataframe, frame_name=None):
    """
    This function writes the data into S3 bucket.
    """
    try:
        logger.info("####### Writing data to target location #######")
        target_data_location = args['target_data_location']
        target_data_format = args['target_data_format']
        now = datetime.datetime.now()
        year = now.year
        month = now.month
        day = now.day
        hour = now.hour
        partition = None
        target_path = None

        if args['target_data_partition'] == 'day':
            partition = f"ingest_year={year:04}/ingest_month={month:02}/ingest_day={day:02}"
        else:
            partition = f"ingest_year={year:04}/ingest_month={month:02}/ingest_day={day:02}/ingest_hour={hour:02}" 

        if frame_name:
            target_path = (f"{target_data_location}/{re.sub('[^A-Za-z0-9]+','_',frame_name)}/{partition}/")
        elif args['json_root_table_name'] and not frame_name:
            target_path = (f"{target_data_location}/{args['json_root_table_name']}/{partition}/")
        else:
            target_path = (f"{target_data_location}/{args['JOB_NAME']}/{partition}/")

        logger.info(f"####### target path: {target_path} #######")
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
    This function processes each micro batch of records.
    If enabled, the complex JSON will be relationlized into multiple
    datasets.
    """
    try: 
        logger.info(f"####### Processing the micro-batch - {str(batchId)} #######")
        if df_raw_data.count() > 0:
            
            stage_location = f"{args['stage_location']}/stage/{args['JOB_NAME']}"
            root_table_name = args['json_root_table_name']

            dyframe_raw_data = DynamicFrame.fromDF(df_raw_data, 
                                                glueContext, 
                                                "from_data_frame")

            if args['relationlize_json_flag'] == 'true':
                logger.info(f"args['relationlize_json_flag']: {args['relationlize_json_flag']}")
                logger.info(f"####### Relationlizing the micro-batch #######")
                data_collections_frame = Relationalize.apply(frame=dyframe_raw_data, 
                                                            staging_path=stage_location, 
                                                            name=root_table_name, 
                                                            transformation_ctx="data_collections_frame")
                
                for frame_name in data_collections_frame.keys():
                    frame = data_collections_frame.select(frame_name)
                    frame.toDF().printSchema()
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
    Main function which initiates the ingestion process
    """
    logger.info("####### Streaming Job is Starting #######")
    environment = args['environment']
    checkpoint_location = f"{args['checkpoint_location']}/checkpoint/{args['JOB_NAME']}"
    window_size_in_secs = f"{args['batch_window_size_secs']} seconds"

    df_raw_data = glueContext.create_data_frame.from_options(
        connection_type="kafka",
        connection_options=get_connection_options(),
        transformation_ctx="df_raw_data",
    )
    logger.info("####### Dynamic Frame with Kafka Connection has been created #######")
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


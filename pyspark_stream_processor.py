#!/usr/bin/env python3
"""
PySpark Structured Streaming Processor
Processes real-time clickstream events from Kafka/Kinesis and performs aggregations.
Stores raw data to S3 and aggregated data to Redshift.
"""

import json
import time
import logging
from datetime import datetime, timezone
from typing import Dict, Optional
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, count, countDistinct, 
    sum as spark_sum, avg as spark_avg, max as spark_max,
    current_timestamp, to_timestamp, date_format,
    regexp_extract, when, lit, struct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, 
    IntegerType, DoubleType, MapType
)
import yaml
import boto3
from botocore.exceptions import ClientError

from setup_logging import setup_logging

class ClickstreamProcessor:
    """Main processor class for handling clickstream data."""
    
    def __init__(self, config_path: str = "config/aws_config.yml"):
        """Initialize the processor with configuration."""
        self.config = self._load_config(config_path)
        self.logger = setup_logging('spark_processor')
        self.spark = None
        
        # Define schema for clickstream events
        self.event_schema = StructType([
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("page_url", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("location", StringType(), True),
            StructField("browser", StringType(), True),
            StructField("referrer", StringType(), True),
            StructField("duration_seconds", DoubleType(), True),
            StructField("metadata", MapType(StringType(), StringType()), True)
        ])
    
    def _load_config(self, config_path: str) -> Dict:
        """Load configuration from YAML file."""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config
        except FileNotFoundError:
            logging.warning(f"Config file {config_path} not found. Using defaults.")
            return {
                'kafka': {
                    'bootstrap_servers': 'localhost:9092',
                    'topic': 'clickstream-events'
                },
                's3': {
                    'bucket': 'clickstream-analytics-raw',
                    'raw_prefix': 'raw-events'
                },
                'redshift': {
                    'jdbc_url': 'jdbc:redshift://cluster.amazonaws.com:5439/dbname',
                    'user': 'username',
                    'password': 'password'
                }
            }
    
    def _setup_spark_session(self) -> SparkSession:
        """Initialize Spark session with required packages."""
        spark_config = {
            "spark.app.name": "ClickstreamAnalyticsProcessor",
            "spark.sql.streaming.kafka.useDeprecatedOffsetFetching": "false",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
            "spark.sql.execution.arrow.pyspark.enabled": "true"
        }
        
        # Add S3 configuration if AWS credentials are available
        if self.config.get('aws'):
            spark_config.update({
                "spark.hadoop.fs.s3a.access.key": self.config['aws'].get('access_key_id', ''),
                "spark.hadoop.fs.s3a.secret.key": self.config['aws'].get('secret_access_key', ''),
                "spark.hadoop.fs.s3a.endpoint": self.config['aws'].get('endpoint', 's3.amazonaws.com')
            })
        
        self.spark = SparkSession.builder \
            .master("local[*]") \
            .config("spark.jars.packages", 
                   "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                   "com.amazon.redshift:redshift-jdbc42:2.1.0.9") \
            .appName("ClickstreamProcessor") \
            .getOrCreate()
        
        # Apply configurations
        for key, value in spark_config.items():
            self.spark.conf.set(key, value)
        
        self.logger.info("Spark session initialized successfully")
        return self.spark
    
    def _read_from_kafka(self) -> 'DataFrame':
        """Read streaming data from Kafka."""
        kafka_config = self.config.get('kafka', {})
        
        kafka_options = {
            "kafka.bootstrap.servers": kafka_config.get('bootstrap_servers', 'localhost:9092'),
            "subscribe": kafka_config.get('topic', 'clickstream-events'),
            "startingOffsets": "latest",
            "failOnDataLoss": "false"
        }
        
        self.logger.info(f"Reading from Kafka with options: {kafka_options}")
        
        return self.spark \
            .readStream \
            .format("kafka") \
            .options(**kafka_options) \
            .load()
    
    def _parse_events(self, df: 'DataFrame') -> 'DataFrame':
        """Parse JSON events and apply schema."""
        return df.select(
            col("key").cast("string"),
            col("value").cast("string"),
            col("timestamp").cast("timestamp"),
            col("partition"),
            col("offset")
        ).select(
            "*",
            from_json(col("value"), self.event_schema).alias("event")
        ).select(
            "*",
            col("event.*")
        ).filter(
            col("user_id").isNotNull()  # Filter out malformed events
        )
    
    def _process_real_time_aggregations(self, df: 'DataFrame') -> Dict[str, 'DataFrame']:
        """Create real-time aggregation streams."""
        
        # Convert timestamp to proper format
        df_with_timestamp = df.withColumn(
            "event_timestamp", 
            to_timestamp(col("timestamp"))
        )
        
        # 1. Page clicks per minute aggregation
        page_clicks_per_minute = df_with_timestamp \
            .filter(col("event_type") == "page_view") \
            .groupBy(
                window(col("event_timestamp"), "1 minute"),
                col("page_url")
            ) \
            .agg(
                count("*").alias("clicks_count"),
                countDistinct("user_id").alias("unique_users"),
                countDistinct("session_id").alias("unique_sessions")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("page_url"),
                col("clicks_count"),
                col("unique_users"),
                col("unique_sessions")
            )
        
        # 2. Active users per 10-minute window
        active_users_window = df_with_timestamp \
            .groupBy(
                window(col("event_timestamp"), "10 minutes")
            ) \
            .agg(
                countDistinct("user_id").alias("active_users"),
                countDistinct("session_id").alias("active_sessions"),
                count("*").alias("total_events")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("active_users"),
                col("active_sessions"),
                col("total_events")
            )
        
        # 3. Device and location analytics
        device_location_stats = df_with_timestamp \
            .groupBy(
                window(col("event_timestamp"), "5 minutes"),
                col("device_type"),
                col("location")
            ) \
            .agg(
                count("*").alias("event_count"),
                countDistinct("user_id").alias("unique_users"),
                spark_avg("duration_seconds").alias("avg_duration")
            ) \
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("device_type"),
                col("location"),
                col("event_count"),
                col("unique_users"),
                col("avg_duration")
            )
        
        return {
            'page_clicks': page_clicks_per_minute,
            'active_users': active_users_window,
            'device_location': device_location_stats
        }
    
    def _write_to_s3_raw(self, df: 'DataFrame') -> 'DataFrame':
        """Write raw events to S3 with partitioning."""
        s3_config = self.config.get('s3', {})
        bucket = s3_config.get('bucket', 'clickstream-analytics-raw')
        raw_prefix = s3_config.get('raw_prefix', 'raw-events')
        
        output_path = f"s3a://{bucket}/{raw_prefix}"
        
        return df.writeStream \
            .format("parquet") \
            .option("path", output_path) \
            .option("checkpointLocation", f"{output_path}/checkpoints") \
            .partitionBy("year", "month", "day", "hour") \
            .outputMode("append") \
            .trigger(processingTime="30 seconds")
    
    def _write_to_redshift_aggregates(self, df: 'DataFrame', table_name: str) -> 'DataFrame':
        """Write aggregated data to Redshift."""
        redshift_config = self.config.get('redshift', {})
        
        jdbc_options = {
            "url": redshift_config.get('jdbc_url'),
            "user": redshift_config.get('user'),
            "password": redshift_config.get('password'),
            "driver": "com.amazon.redshift.jdbc42.Driver",
            "dbtable": table_name
        }
        
        return df.writeStream \
            .format("jdbc") \
            .options(**jdbc_options) \
            .outputMode("append") \
            .trigger(processingTime="60 seconds")
    
    def _write_to_console_debug(self, df: 'DataFrame', output_name: str) -> 'DataFrame':
        """Write debug output to console."""
        return df.writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", 100) \
            .trigger(processingTime="10 seconds")
    
    def run_streaming_job(self, debug_mode: bool = False):
        """Main streaming job function."""
        try:
            self.logger.info("Starting streaming job...")
            
            # Setup Spark session
            spark = self._setup_spark_session()
            
            # Read from Kafka
            kafka_df = self._read_from_kafka()
            
            # Parse events
            parsed_df = self._parse_events(kafka_df)
            
            # Add partitioning columns for S3
            df_with_partitions = parsed_df.withColumn(
                "processing_timestamp", current_timestamp()
            ).withColumn(
                "year", date_format(col("processing_timestamp"), "yyyy")
            ).withColumn(
                "month", date_format(col("processing_timestamp"), "MM")
            ).withColumn(
                "day", date_format(col("processing_timestamp"), "dd")
            ).withColumn(
                "hour", date_format(col("processing_timestamp"), "HH")
            )
            
            # Process aggregations
            aggregations = self._process_real_time_aggregations(df_with_partitions)
            
            if debug_mode:
                self.logger.info("Running in debug mode - output to console")
                
                # Debug streams
                raw_console = df_with_partitions.writeStream \
                    .outputMode("append") \
                    .format("console") \
                    .option("truncate", "false") \
                    .trigger(processingTime="30 seconds") \
                    .start()
                
                page_console = self._write_to_console_debug(
                    aggregations['page_clicks'], "page_clicks"
                ).start()
                
                users_console = self._write_to_console_debug(
                    aggregations['active_users'], "active_users"
                ).start()
                
                # Wait for termination
                raw_console.awaitTermination()
                page_console.awaitTermination()
                users_console.awaitTermination()
                
            else:
                self.logger.info("Running in production mode")
                
                # Production streams
                raw_s3_stream = self._write_to_s3_raw(df_with_partitions).start()
                
                page_redshift_stream = self._write_to_redshift_aggregates(
                    aggregations['page_clicks'], 
                    "clickstream_aggregates"
                ).start()
                
                users_redshift_stream = self._write_to_redshift_aggregates(
                    aggregations['active_users'],
                    "active_users_metrics"
                ).start()
                
                device_redshift_stream = self._write_to_redshift_aggregates(
                    aggregations['device_location'],
                    "device_location_analytics"
                ).start()
                
                # Wait for termination
                stream_queries = [
                    raw_s3_stream, page_redshift_stream, 
                    users_redshift_stream, device_redshift_stream
                ]
                
                for stream in stream_queries:
                    stream.awaitTermination()
        
        except Exception as e:
            self.logger.error(f"Streaming job failed: {e}", exc_info=True)
            raise
        finally:
            if self.spark:
                self.spark.stop()
                self.logger.info("Spark session stopped")

def main():
    """Main function."""
    import argparse
    
    parser = argparse.ArgumentParser(description='Process clickstream events')
    parser.add_argument('--config', default='config/aws_config.yml',
                       help='Configuration file path')
    parser.add_argument('--debug', action='store_true',
                       help='Run in debug mode with console output')
    
    args = parser.parse_args()
    
    # Initialize and run processor
    processor = ClickstreamProcessor(args.config)
    processor.run_streaming_job(debug_mode=args.debug)

if __name__ == "__main__":
    main()

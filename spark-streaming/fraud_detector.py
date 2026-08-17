import os
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class FraudDetector:
    def __init__(self):
        kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        master = os.getenv('SPARK_MASTER_URL', 'local[*]')

        self.spark = SparkSession.builder \
            .appName("FraudDetection") \
            .master(master) \
            .config("spark.sql.shuffle.partitions", "4") \
            .config("spark.streaming.stopGracefullyOnShutdown", "true") \
            .config("spark.sql.adaptive.enabled", "false") \
            .config("spark.sql.streaming.schemaInference", "true") \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel("WARN")
        self.kafka_servers = kafka_servers
        logger.info(f"Spark initialized with master: {master}")

    def get_schema(self):
        """Define transaction schema"""
        return StructType([
            StructField("transaction_id", StringType()),
            StructField("user_id", StringType()),
            StructField("timestamp", StringType()),
            StructField("event_time", LongType()),
            StructField("amount", DoubleType()),
            StructField("currency", StringType()),
            StructField("merchant", StringType()),
            StructField("location", StringType()),
            StructField("payment_method", StringType()),
            StructField("card_last4", StringType()),
            StructField("device_id", StringType()),
            StructField("ip_address", StringType()),
            StructField("fraud_type", StringType(), True),
            StructField("fraud_score", DoubleType(), True),
            StructField("velocity_flag", BooleanType(), True)
        ])

    def read_stream(self):
        """Read from Kafka"""
        return self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("subscribe", "transactions") \
            .option("startingOffsets", "latest") \
            .option("maxOffsetsPerTrigger", "1000") \
            .option("failOnDataLoss", "false") \
            .load() \
            .select(
            from_json(
                col("value").cast("string"),
                self.get_schema()
            ).alias("data")
        ).select("data.*") \
            .withColumn("event_timestamp", from_unixtime(col("event_time") / 1000).cast(TimestampType()))

    def detect_fraud(self, df):
        """Apply fraud detection rules for streaming data"""

        # 1. Amount spike detection (> $1000)
        is_amount_spike = col("amount") > 1000

        # 2. High-risk locations / location anomaly
        is_location_mismatch = (col("location").isin("RU", "CN", "NG", "VN", "KP", "IR")) | (col("fraud_type") == "location_mismatch")

        # 3. High velocity detection
        is_velocity = (col("velocity_flag") == True) | (col("fraud_type") == "velocity")

        # 4. Explicit fraud type
        has_explicit_fraud = col("fraud_type").isNotNull()

        fraud_score_expr = (
            when(is_amount_spike, lit(0.85))
            .when(is_location_mismatch, lit(0.75))
            .when(is_velocity, lit(0.70))
            .when(has_explicit_fraud, coalesce(col("fraud_score"), lit(0.80)))
            .otherwise(lit(0.0))
        )

        fraud_flags_expr = concat_ws(", ",
            when(is_amount_spike, lit("AMOUNT_SPIKE")),
            when(is_location_mismatch, lit("LOCATION_MISMATCH")),
            when(is_velocity, lit("HIGH_VELOCITY")),
            when(has_explicit_fraud & ~is_amount_spike & ~is_location_mismatch & ~is_velocity, col("fraud_type"))
        )

        fraud_df = df.withColumn("computed_score", fraud_score_expr) \
            .withColumn("computed_flags", fraud_flags_expr) \
            .withColumn(
                "final_score",
                when(col("fraud_score").isNotNull(), col("fraud_score")).otherwise(col("computed_score"))
            ) \
            .withColumn(
                "final_flags",
                when(length(col("computed_flags")) > 0, col("computed_flags")).otherwise(
                    coalesce(col("fraud_type"), lit("SUSPICIOUS_ACTIVITY"))
                )
            ) \
            .drop("fraud_score", "fraud_flags") \
            .withColumnRenamed("final_score", "fraud_score") \
            .withColumnRenamed("final_flags", "fraud_flags") \
            .filter(col("fraud_score") >= 0.5)

        return fraud_df

    def write_to_kafka(self, df):
        """Write fraud alerts to Kafka"""
        return df.select(
            to_json(
                struct(
                    col("transaction_id"),
                    col("user_id"),
                    col("event_timestamp"),
                    col("amount"),
                    col("merchant"),
                    col("location"),
                    col("fraud_score"),
                    col("fraud_flags"),
                    col("device_id"),
                    lit(current_timestamp()).alias("detection_time")
                )
            ).alias("value")
        ).writeStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_servers) \
            .option("topic", "fraud-alerts") \
            .option("checkpointLocation", "/tmp/checkpoints/fraud-alerts") \
            .outputMode("append") \
            .trigger(processingTime="10 seconds") \
            .start()

    def write_to_console(self, df):
        """Debug output to console"""
        return df.select(
            col("transaction_id"),
            col("user_id"),
            col("amount"),
            col("fraud_score"),
            col("fraud_flags"),
            col("event_timestamp")
        ).writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", False) \
            .trigger(processingTime="5 seconds") \
            .start()

    def run(self):
        """Main execution"""
        logger.info("Starting Fraud Detection Stream...")

        # Read stream
        raw_stream = self.read_stream()

        # Detect fraud
        fraud_stream = self.detect_fraud(raw_stream)

        # Write to console (debug)
        console_query = self.write_to_console(fraud_stream)

        # Write to Kafka (production)
        kafka_query = self.write_to_kafka(fraud_stream)

        # Wait for termination
        self.spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    detector = FraudDetector()
    detector.run()
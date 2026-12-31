import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

RAW_SCHEMA = StructType([
    StructField("account_id", StringType(), True),
    StructField("event_date", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("_corrupt_record", StringType(), True),
])

def build_spark(app_name: str = "model-platform-feature-pipeline") -> SparkSession:
    cores = os.environ.get("SLURM_CPUS_PER_TASK", "2")
    return (
        SparkSession.builder.appName(app_name)
        .master(f"local[{cores}]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

def run_pipeline(spark: SparkSession, input_path: str, curated_path: str, dlq_path: str) -> dict:
    raw_df = (
        spark.read.schema(RAW_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(input_path)
    )

    is_poison = (
        F.col("_corrupt_record").isNotNull()
        | F.col("account_id").isNull()
        | F.col("event_date").isNull()
        | F.col("amount").isNull()
        | (F.col("amount") < 0)
    )

    poison_df = raw_df.filter(is_poison).select(
        F.coalesce(F.col("_corrupt_record"), F.to_json(F.struct("account_id", "event_date", "amount"))).alias("raw_record"),
        F.current_timestamp().alias("quarantined_at"),
    )

    valid_df = raw_df.filter(~is_poison).drop("_corrupt_record")

    salted_df = valid_df.withColumn("salt", (F.rand(seed=42) * 4).cast("int"))
    partial_agg = salted_df.groupBy("account_id", "event_date", "salt").agg(
        F.count("*").alias("partial_tx_count"),
        F.sum("amount").alias("partial_tx_sum"),
    )
    features_df = partial_agg.groupBy("account_id", "event_date").agg(
        F.sum("partial_tx_count").alias("tx_count"),
        F.round(F.sum("partial_tx_sum"), 2).alias("tx_total_amount"),
    )

    poison_count = poison_df.count()
    feature_count = features_df.count()

    if poison_count > 0:
        poison_df.write.mode("overwrite").parquet(dlq_path)

    features_df.write.mode("overwrite").partitionBy("event_date").parquet(curated_path)
    return {"valid_groups": feature_count, "quarantined_records": poison_count}

if __name__ == "__main__":
    spark_session = build_spark()
    try:
        metrics = run_pipeline(spark_session, sys.argv[1], sys.argv[2], sys.argv[3])
        print(f"PIPELINE_COMPLETE: {metrics}")
    finally:
        spark_session.stop()

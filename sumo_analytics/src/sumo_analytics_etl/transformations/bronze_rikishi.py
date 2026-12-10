"""Lakeflow Declarative Pipeline Bronze Auto Loader ingestion for rikishi snapshots."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from sumo_analytics.rikishi import add_snapshot_metadata


def _pipeline_conf(key: str, default: str) -> str:
    spark = SparkSession.getActiveSession()
    return spark.conf.get(key, default) if spark is not None else default


BRONZE_SCHEMA = _pipeline_conf("sumo.bronze_schema", "bronze")
BRONZE_RIKISHI_TABLE = f"{BRONZE_SCHEMA}.rikishi_events"


@dp.table(
    name=BRONZE_RIKISHI_TABLE,
    comment="Append-only raw VARIANT snapshots of rikishi ingested from UC Volume JSONL files",
)
def bronze_rikishi_events():
    spark = SparkSession.active()
    landing_path = spark.conf.get("sumo.raw_rikishi_landing_path")

    raw_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("singleVariantColumn", "raw_payload")
        .load(landing_path)
    )
    return add_snapshot_metadata(raw_df)

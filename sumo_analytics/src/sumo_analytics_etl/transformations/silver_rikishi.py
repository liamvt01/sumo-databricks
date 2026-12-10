"""Lakeflow Declarative Pipeline transformations for Silver rikishi SCD Type 2."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sumo_analytics.rikishi import (
    RIKISHI_EXCLUDED_TARGET_COLUMNS,
    RIKISHI_SEQUENCE_COLUMN,
    RIKISHI_TRACKED_HISTORY_COLUMNS,
    parse_rikishi_events,
)


def _pipeline_conf(key: str, default: str) -> str:
    spark = SparkSession.getActiveSession()
    return spark.conf.get(key, default) if spark is not None else default


BRONZE_SCHEMA = _pipeline_conf("sumo.bronze_schema", "bronze")
SILVER_SCHEMA = _pipeline_conf("sumo.silver_schema", "silver")

BRONZE_RIKISHI_TABLE = f"{BRONZE_SCHEMA}.rikishi_events"
SILVER_DIM_RIKISHI_TABLE = f"{SILVER_SCHEMA}.dim_rikishi"
SILVER_DIM_RIKISHI_CURRENT_TABLE = f"{SILVER_SCHEMA}.dim_rikishi_current"


@dp.temporary_view(
    name="rikishi_events_parsed",
    comment="Typed Silver stream parsed from Bronze VARIANT rikishi snapshots",
)
@dp.expect_or_drop("valid_id", "id IS NOT NULL")
@dp.expect_or_drop("valid_snapshot_timestamp", "snapshot_timestamp IS NOT NULL")
def rikishi_events_parsed():
    spark = SparkSession.active()
    bronze_df = spark.readStream.table(BRONZE_RIKISHI_TABLE)
    return parse_rikishi_events(bronze_df)


dp.create_streaming_table(
    name=SILVER_DIM_RIKISHI_TABLE,
    comment="SCD Type 2 dimension for all active and historical rikishi",
)

dp.create_auto_cdc_flow(
    target=SILVER_DIM_RIKISHI_TABLE,
    source="rikishi_events_parsed",
    keys=["id"],
    sequence_by=F.col(RIKISHI_SEQUENCE_COLUMN),
    except_column_list=RIKISHI_EXCLUDED_TARGET_COLUMNS,
    stored_as_scd_type=2,
    track_history_column_list=RIKISHI_TRACKED_HISTORY_COLUMNS,
)


@dp.materialized_view(
    name=SILVER_DIM_RIKISHI_CURRENT_TABLE,
    comment="Latest version of every rikishi from the dim_rikishi SCD Type 2 table",
)
def dim_rikishi_current():
    spark = SparkSession.active()
    return spark.read.table(SILVER_DIM_RIKISHI_TABLE).filter(F.col("__END_AT").isNull())

"""Shared schema definitions and transformations for rikishi datasets."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

RIKISHI_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), False),
        StructField("sumodbId", IntegerType(), True),
        StructField("nskId", IntegerType(), True),
        StructField("shikonaEn", StringType(), True),
        StructField("shikonaJp", StringType(), True),
        StructField("heya", StringType(), True),
        StructField("birthDate", StringType(), True),
        StructField("shusshin", StringType(), True),
        StructField("debut", StringType(), True),
        StructField("intai", StringType(), True),
    ]
)

RIKISHI_TRACKED_HISTORY_COLUMNS = [
    "shikona_en",
    "shikona_jp",
    "heya",
    "intai_date",
]

RIKISHI_SEQUENCE_COLUMN = "snapshot_timestamp"

RIKISHI_EXCLUDED_TARGET_COLUMNS = [
    "snapshot_timestamp",
    "snapshot_date",
    "load_timestamp",
]

SNAPSHOT_FILENAME_REGEX = r"rikishi_(\d{8}T\d{6}Z)\.jsonl"
SNAPSHOT_TIMESTAMP_FORMAT = "yyyyMMdd'T'HHmmss'Z'"


def add_snapshot_metadata(raw_df: DataFrame, file_path_col: str = "_metadata.file_path") -> DataFrame:
    """Attach file path and snapshot timestamps extracted from rikishi_<ts>.jsonl filenames."""
    return (
        raw_df.withColumn("file_name", F.col(file_path_col))
        .withColumn(
            "snapshot_timestamp_string",
            F.regexp_extract(F.col("file_name"), SNAPSHOT_FILENAME_REGEX, 1),
        )
        .withColumn(
            "snapshot_timestamp",
            F.try_to_timestamp(F.col("snapshot_timestamp_string"), F.lit(SNAPSHOT_TIMESTAMP_FORMAT)),
        )
        .withColumn("snapshot_date", F.to_date(F.col("snapshot_timestamp")))
        .withColumn("load_timestamp", F.current_timestamp())
    )


def parse_rikishi_events(bronze_df: DataFrame) -> DataFrame:
    """Parse Bronze VARIANT rikishi_events rows into a typed Silver schema."""
    schema_ddl = RIKISHI_SCHEMA.simpleString()
    parsed = bronze_df.withColumn(
        "r",
        F.expr(f"try_variant_get(raw_payload, '$', '{schema_ddl}')"),
    )

    return parsed.select(
        F.col("snapshot_timestamp"),
        F.col("snapshot_date"),
        F.col("load_timestamp"),
        F.col("r.id").alias("id"),
        F.col("r.sumodbId").alias("sumodb_id"),
        F.when(F.col("r.nskId") != 0, F.col("r.nskId")).alias("nsk_id"),
        F.col("r.shikonaEn").alias("shikona_en"),
        F.col("r.shikonaJp").alias("shikona_jp"),
        F.col("r.heya").alias("heya"),
        F.to_date(F.try_to_timestamp(F.col("r.birthDate"))).alias("birth_date"),
        F.col("r.shusshin").alias("shusshin"),
        F.col("r.debut").alias("debut"),
        F.to_date(F.try_to_timestamp(F.col("r.intai"))).alias("intai_date"),
    )

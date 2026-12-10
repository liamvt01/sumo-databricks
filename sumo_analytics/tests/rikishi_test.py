import datetime
import json

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampType

from sumo_analytics.rikishi import (
    RIKISHI_TRACKED_HISTORY_COLUMNS,
    parse_rikishi_events,
)


def _make_bronze_df(spark, records: list[dict]):
    ts = datetime.datetime(2026, 12, 10, 2, 54, 22)
    load_ts = datetime.datetime(2026, 12, 10, 2, 56, 34)
    schema = StructType(
        [
            StructField("raw_json", StringType(), False),
            StructField("snapshot_timestamp", TimestampType(), False),
            StructField("snapshot_date", DateType(), False),
            StructField("load_timestamp", TimestampType(), False),
        ]
    )
    rows = [(json.dumps(r, ensure_ascii=False), ts, ts.date(), load_ts) for r in records]
    return (
        spark.createDataFrame(rows, schema=schema)
        .withColumn("raw_payload", F.expr("parse_json(raw_json)"))
        .drop("raw_json")
    )


def test_parse_rikishi_events_active_and_retired(spark):
    records = [
        {
            "id": 1,
            "sumodbId": 12191,
            "nskId": 0,
            "shikonaEn": "Takakeisho Takanobu",
            "heya": "Tokiwayama",
            "birthDate": "1996-08-05T00:00:00Z",
            "shusshin": "Hyogo-ken, Ashiya-shi",
            "height": 173,
            "weight": 149,
            "debut": "201409",
            "intai": "2024-09-01T00:00:00Z",
            "shikonaHistory": [{"bashoId": "201409", "shikonaEn": "Sato Takanobu"}],
        },
        {
            "id": 2,
            "sumodbId": 12291,
            "nskId": 3682,
            "shikonaEn": "Asanoyama",
            "shikonaJp": "朝乃山　広暉",
            "currentRank": "Maegashira 1 East",
            "heya": "Takasago",
            "birthDate": "1994-03-01T00:00:00Z",
            "shusshin": "Toyama-ken, Toyama-shi",
            "debut": "201603",
        },
    ]

    result = parse_rikishi_events(_make_bronze_df(spark, records)).orderBy("id").collect()
    assert len(result) == 2

    retired, active = result[0], result[1]

    # Retired wrestler: nskId=0 becomes NULL, omitted shikonaJp becomes NULL, intai parsed as DATE
    assert retired.id == 1
    assert retired.sumodb_id == 12191
    assert retired.nsk_id is None
    assert retired.shikona_en == "Takakeisho Takanobu"
    assert retired.shikona_jp is None
    assert retired.heya == "Tokiwayama"
    assert retired.birth_date == datetime.date(1996, 8, 5)
    assert retired.shusshin == "Hyogo-ken, Ashiya-shi"
    assert retired.debut == "201409"
    assert retired.intai_date == datetime.date(2024, 9, 1)

    # Active wrestler: non-zero nskId and shikonaJp preserved, omitted intai becomes NULL
    assert active.id == 2
    assert active.nsk_id == 3682
    assert active.shikona_jp == "朝乃山　広暉"
    assert active.intai_date is None

    # All tracked SCD2 columns exist in the parsed output
    output_cols = set(retired.asDict().keys())
    assert set(RIKISHI_TRACKED_HISTORY_COLUMNS).issubset(output_cols)


def test_parse_rikishi_events_malformed_date_does_not_null_row(spark):
    records = [
        {
            "id": 9999,
            "sumodbId": 9999,
            "shikonaEn": "Historic Rikishi",
            "birthDate": "not-a-date",
        }
    ]
    row = parse_rikishi_events(_make_bronze_df(spark, records)).collect()[0]
    assert row.id == 9999
    assert row.shikona_en == "Historic Rikishi"
    assert row.birth_date is None

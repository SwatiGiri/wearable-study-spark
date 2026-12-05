"""Generate deterministic study enrollment and versioned daily wearable uploads."""
import argparse
from pathlib import Path

from pyspark.sql import functions as F

from pipeline import spark_session

STUDY_START = "2025-08-01"
STUDY_DAYS = 28


def generate(spark, output, participants):
    people = spark.range(participants).selectExpr(
        "id AS participant_number",
        "format_string('P%08d', id) AS participant_id",
        "IF(id % 2 = 0, 'standard', 'rollout') AS cohort",
        f"DATE '{STUDY_START}' AS start_date",
        f"date_add(DATE '{STUDY_START}', {STUDY_DAYS}) AS end_date",
    )
    people.drop("participant_number").write.parquet(str(output / "enrollment"))
    days = spark.range(STUDY_DAYS).selectExpr("CAST(id AS INT) AS day_offset")
    uploads = people.crossJoin(F.broadcast(days)).where(
        "NOT (cohort = 'rollout' AND day_offset >= 14 AND participant_number % 8 = 1)"
    ).selectExpr(
        "concat(participant_id, '-', day_offset) AS event_id",
        "participant_id",
        "concat(date_add(start_date, day_offset), 'T23:00:00Z') AS observed_at",
        "IF(day_offset < 14, 1, 2) AS schema_version",
        "3000 + (participant_number * 131 + day_offset * 29) % 8500 AS steps",
        "300 + (participant_number * 17 + day_offset * 13) % 180 AS sleep_minutes",
        f"participant_number * {STUDY_DAYS} + day_offset AS row_number",
    ).selectExpr(
        "row_number",
        """
        CASE WHEN row_number % 1999 = 109 THEN '{invalid'
             WHEN schema_version = 1 THEN to_json(named_struct(
                 'event_id', event_id, 'participant_id', participant_id,
                 'observed_at', observed_at, 'schema_version', schema_version,
                 'steps', steps, 'sleep_minutes', sleep_minutes))
             ELSE to_json(named_struct(
                 'event_id', event_id, 'participant_id', participant_id,
                 'observed_at', observed_at, 'schema_version', schema_version,
                 'metrics', named_struct('step_count', steps, 'sleep_seconds', sleep_minutes * 60)))
        END AS value
        """,
    )
    uploads.select("value").unionByName(
        uploads.where("row_number % 997 = 7").select("value")
    ).write.option("compression", "gzip").text(str(output / "uploads"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--participants", type=int, default=400)
    args = parser.parse_args()
    if args.participants < 1:
        parser.error("--participants must be positive")
    if args.output.exists():
        parser.error("--output must point to a fresh directory")
    spark = spark_session("wearable-study-generator")
    try:
        generate(spark, args.output.absolute(), args.participants)
    finally:
        spark.stop()

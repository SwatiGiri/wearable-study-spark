"""Build a validated wearable-study snapshot and its data-quality report."""
import argparse
import json
from pathlib import Path
import shutil
import tempfile

from pyspark.sql import SparkSession, Window, functions as F

ROOT = Path(__file__).resolve().parent
ENVELOPE = """
    event_id STRING, participant_id STRING, observed_at STRING, schema_version INT,
    steps BIGINT, sleep_minutes BIGINT,
    metrics STRUCT<step_count: BIGINT, sleep_seconds: BIGINT>, _corrupt_record STRING
"""
MAX_REJECTED_RATE = 0.02


def spark_session(name):
    return (
        SparkSession.builder.appName(name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def read_enrollment(spark, path):
    roster = spark.read.parquet(str(path)).select(
        "participant_id", "cohort", "start_date", "end_date"
    )
    if roster.where("""
        participant_id IS NULL OR trim(participant_id) = '' OR
        cohort IS NULL OR trim(cohort) = '' OR
        start_date IS NULL OR end_date IS NULL OR end_date <= start_date
    """).take(1):
        raise ValueError("Enrollment contains invalid participant keys, cohorts, or dates")
    if roster.groupBy("participant_id").count().where("count > 1").take(1):
        raise ValueError("Enrollment must contain at most one row per participant")
    return roster


def classify_uploads(raw, enrollment):
    parsed = raw.select(
        "raw_json", "copies",
        F.from_json("raw_json", ENVELOPE, {"mode": "PERMISSIVE"}).alias("event"),
    ).select("raw_json", "copies", "event.*")
    normalized = parsed.selectExpr(
        "raw_json", "copies", "_corrupt_record", "event_id", "participant_id", "schema_version",
        "observed_at",
        "CASE schema_version WHEN 1 THEN steps WHEN 2 THEN metrics.step_count END AS steps",
        """
        CASE schema_version
            WHEN 1 THEN cast(sleep_minutes AS DOUBLE)
            WHEN 2 THEN metrics.sleep_seconds / 60.0
        END AS sleep_minutes
        """,
    ).withColumn(
        "observed_at",
        F.try_to_timestamp("observed_at", F.lit("yyyy-MM-dd'T'HH:mm:ss[.SSSSSSSSS]XXX")),
    ).withColumn("study_date", F.to_date("observed_at"))
    validated = normalized.join(enrollment, "participant_id", "left").withColumn(
        "validation_issue",
        F.expr("""
            CASE
                WHEN _corrupt_record IS NOT NULL THEN 'invalid_json_or_field_type'
                WHEN event_id IS NULL OR trim(event_id) = '' OR
                     participant_id IS NULL OR trim(participant_id) = '' THEN 'missing_key'
                WHEN schema_version IS NULL OR schema_version NOT IN (1, 2)
                    THEN 'unsupported_schema'
                WHEN observed_at IS NULL THEN 'invalid_timestamp'
                WHEN cohort IS NULL THEN 'unknown_participant'
                WHEN study_date < start_date OR study_date >= end_date THEN 'outside_enrollment'
                WHEN steps IS NULL OR steps NOT BETWEEN 0 AND 100000 OR
                     sleep_minutes IS NULL OR sleep_minutes NOT BETWEEN 0 AND 1440
                    THEN 'invalid_metric'
            END
        """),
    )
    # Multiple distinct, valid JSON lines for one event ID are ambiguous.
    event_window = Window.partitionBy(
        "event_id", F.when(F.col("event_id").isNull(), F.col("raw_json"))
    )
    validated = validated.withColumn(
        "valid_variants",
        F.when(F.col("event_id").isNotNull(), F.count_if(
            F.col("validation_issue").isNull()
        ).over(event_window)),
    ).withColumn(
        "issue",
        F.coalesce("validation_issue",
                   F.when(F.col("valid_variants") > 1, F.lit("event_id_conflict"))),
    )
    # Daily summaries are snapshots. The latest valid upload for each day wins.
    daily_window = Window.partitionBy(
        "participant_id", "study_date", F.when(F.col("issue").isNotNull(), F.col("raw_json"))
    ).orderBy(
        F.col("observed_at").desc_nulls_last(), F.col("event_id").desc_nulls_last(),
    )
    return validated.withColumn(
        "disposition",
        F.coalesce("issue", F.when(F.row_number().over(daily_window) == 1, F.lit("accepted"))
                   .otherwise(F.lit("superseded"))),
    ).select(
        "event_id", "participant_id", "schema_version", "observed_at", "study_date",
        "steps", "sleep_minutes", "raw_json", "copies", "disposition",
    )


def build_snapshot(spark, source, stage):
    enrollment = read_enrollment(spark, source / "enrollment")
    raw = spark.read.text(str(source / "uploads")).toDF("raw_json")
    classified = classify_uploads(raw.groupBy("raw_json").agg(F.count("*").alias("copies")),
                                  enrollment).persist()
    try:
        rows = classified.groupBy("disposition").agg(
            F.count("*").alias("unique_lines"), F.sum("copies").alias("raw_lines")
        ).collect()
        dispositions = {r.disposition: r.unique_lines for r in rows}
        total = sum(r.raw_lines for r in rows)
        unique = sum(dispositions.values())
        accepted = dispositions.get("accepted", 0)
        superseded = dispositions.get("superseded", 0)
        rejected = unique - accepted - superseded
        rejected_raw = sum(r.raw_lines for r in rows if r.disposition not in {
            "accepted", "superseded",
        })
        unique_rejection_rate = rejected / unique if unique else None
        raw_rejection_rate = rejected_raw / total if total else None
        passed = (accepted > 0 and unique_rejection_rate <= MAX_REJECTED_RATE
                  and raw_rejection_rate <= MAX_REJECTED_RATE)
        quality = {
            "status": "passed" if passed else "blocked",
            "input_lines": total,
            "exact_replays": total - unique,
            "unique_lines": unique,
            "accepted_days": accepted,
            "superseded_uploads": superseded,
            "quarantined_lines": rejected,
            "unique_rejection_rate": unique_rejection_rate,
            "raw_rejection_rate": raw_rejection_rate,
            "quarantined_input_lines": rejected_raw,
            "max_rejection_rate": MAX_REJECTED_RATE,
            "dispositions": dispositions,
        }
        classified.where("disposition NOT IN ('accepted', 'superseded')").select(
            "event_id", "participant_id", "schema_version", "disposition", "copies", "raw_json"
        ).write.parquet(str(stage / "quarantine"))
        if passed:
            clean = classified.where("disposition = 'accepted'").drop(
                "raw_json", "copies", "disposition"
            )
            clean.write.partitionBy("study_date").parquet(str(stage / "accepted_upload"))
            expected = enrollment.selectExpr(
                "participant_id", "cohort",
                "explode(sequence(start_date, date_sub(end_date, 1))) AS study_date",
            )
            expected.join(clean, ["participant_id", "study_date"], "left").write.partitionBy(
                "study_date"
            ).parquet(str(stage / "participant_day"))
            spark.read.parquet(str(stage / "participant_day")).createOrReplaceTempView(
                "participant_day"
            )
            coverage = spark.sql((ROOT / "sql" / "coverage.sql").read_text())
            coverage.write.parquet(str(stage / "cohort_day"))
            alerts = coverage.where("alert IS NOT NULL").select(
                "cohort", F.col("study_date").cast("string").alias("study_date"),
                "coverage_rate", "coverage_change", "alert",
            ).orderBy("cohort", "study_date")
            alerts.write.mode("error").option("header", True).csv(str(stage / "coverage_alerts"))
            quality["coverage_alerts"] = alerts.count()
        (stage / "quality.json").write_text(json.dumps(quality, indent=2, sort_keys=True) + "\n")
        return quality
    finally:
        classified.unpersist()


def publish(spark, source, output):
    output = output.absolute()
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        raise FileExistsError(f"Snapshot already exists: {output}")
    stage = Path(tempfile.mkdtemp(prefix=f".{output.name}-", dir=output.parent))
    try:
        quality = build_snapshot(spark, source.absolute(), stage)
        # A completed snapshot is nonempty. A concurrent rename to that same path fails.
        stage.rename(output)
        return quality
    finally:
        if stage.exists():
            shutil.rmtree(stage)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    spark = spark_session("wearable-study-pipeline")
    try:
        quality = publish(spark, args.input, args.output)
        print(json.dumps(quality, indent=2, sort_keys=True))
    finally:
        spark.stop()
    raise SystemExit(0 if quality["status"] == "passed" else 2)

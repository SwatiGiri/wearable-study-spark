"""Integration tests for the reporting grain and snapshot quality gate."""
import json
from pathlib import Path
import tempfile
import unittest

from generate import generate
from pipeline import classify_uploads, publish, read_enrollment, spark_session


def upload(event_id, stamp, *, steps=4000, participant="P00000000"):
    return json.dumps({
        "event_id": event_id, "participant_id": participant, "schema_version": 2,
        "observed_at": stamp, "metrics": {"step_count": steps, "sleep_seconds": 21660},
    })


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark_session("wearable-study-tests")
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.addClassCleanup(cls.spark.stop)
        cls.root = Path(cls.temp.name)
        cls.source = cls.root / "source"
        generate(cls.spark, cls.source, 40)

    def test_normalization_and_revisions(self):
        enrollment = read_enrollment(self.spark, self.source / "enrollment")
        raw = self.spark.createDataFrame([
            (upload("initial", "2025-08-01T00:00:00Z"), 2),
            (upload("revision", "2025-07-31T18:00:00.123-07:00"), 1),
            (upload("conflict", "2025-08-03T05:00:00Z"), 1),
            (upload("conflict", "2025-08-03T05:00:00Z", steps=4500), 1),
            (upload("bad_time", "2025-08-99T05:00:00Z"), 1),
            (upload("ended", "2025-08-29T05:00:00Z"), 1),
            (upload("unknown", "2025-08-01T05:00:00Z", participant="missing"), 1),
            (upload("invalid", "2025-08-04T05:00:00Z", steps=-1), 1),
        ], ["raw_json", "copies"])
        rows = classify_uploads(raw, enrollment).collect()
        self.assertEqual([r.disposition for r in rows if r.event_id == "conflict"],
                         ["event_id_conflict", "event_id_conflict"])
        by_event = {r.event_id: r for r in rows}
        self.assertEqual(by_event["initial"].disposition, "superseded")
        self.assertEqual(by_event["revision"].disposition, "accepted")
        self.assertEqual(by_event["revision"].sleep_minutes, 361.0)
        self.assertEqual(by_event["revision"].study_date.isoformat(), "2025-08-01")
        self.assertEqual(by_event["bad_time"].disposition, "invalid_timestamp")
        self.assertEqual(by_event["ended"].disposition, "outside_enrollment")
        self.assertEqual(by_event["unknown"].disposition, "unknown_participant")
        self.assertEqual(by_event["invalid"].disposition, "invalid_metric")

    def test_published_snapshot_retains_non_reporting_days(self):
        output = self.root / "passed"
        result = publish(self.spark, self.source, output)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["exact_replays"], 2)
        self.assertEqual(result["coverage_alerts"], 14)
        days = self.spark.read.parquet(str(output / "participant_day"))
        self.assertEqual(days.count(), 40 * 28)
        self.assertEqual(days.where("event_id IS NULL").count(), 71)
        coverage = self.spark.read.parquet(str(output / "cohort_day"))
        alert = coverage.where("cohort = 'rollout' AND study_date = DATE '2025-08-15'").first()
        self.assertAlmostEqual(alert.coverage_rate, 0.75)
        self.assertEqual(alert.alert, "below_coverage_floor")
        with self.assertRaises(FileExistsError):
            publish(self.spark, self.source, output)

    def test_malformed_replays_can_block_publication(self):
        source = self.root / "bad_source"
        (source / "uploads").mkdir(parents=True)
        (source / "enrollment").symlink_to(self.source / "enrollment")
        records = [
            upload(f"e-{i}-{day}", f"2025-08-{day:02d}T05:00:00Z", participant=f"P{i:08d}")
            for i in range(30) for day in (1, 2)
        ]
        (source / "uploads" / "batch.jsonl").write_text("\n".join(records + ["{bad"] * 5))
        output = self.root / "blocked"
        result = publish(self.spark, source, output)
        self.assertEqual(result["status"], "blocked")
        self.assertLess(result["unique_rejection_rate"], result["max_rejection_rate"])
        self.assertGreater(result["raw_rejection_rate"], result["max_rejection_rate"])
        self.assertEqual(result["exact_replays"], 4)
        self.assertEqual(result["quarantined_input_lines"], 5)
        self.assertTrue((output / "quality.json").is_file())
        self.assertTrue((output / "quarantine").is_dir())
        self.assertFalse((output / "participant_day").exists())

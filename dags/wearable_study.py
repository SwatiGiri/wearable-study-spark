"""Run one immutable study snapshot from a local input directory."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess

from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, get_current_context, task

ROOT = Path(__file__).resolve().parents[1]


@dag(schedule=None, catchup=False, tags=["spark", "wearables"])
def wearable_study():
    @task(retries=1)
    def build_snapshot():
        context = get_current_context()
        run_key = sha256(context["run_id"].encode()).hexdigest()[:24]
        input_path = Path(os.environ["WEARABLE_STUDY_INPUT"]).resolve()
        output_path = Path(os.environ["WEARABLE_STUDY_OUTPUT"]).resolve() / run_key
        report = output_path / "quality.json"

        if not report.is_file():
            command = [
                os.environ.get("WEARABLE_SPARK_SUBMIT", "spark-submit"),
                "--master", "local[4]",
                "--conf", "spark.sql.shuffle.partitions=16",
                str(ROOT / "pipeline.py"),
                "--input", str(input_path), "--output", str(output_path),
            ]
            subprocess.run(command, check=False)
            if not report.is_file():
                raise RuntimeError(f"Spark did not publish a report for {output_path}")

        quality = json.loads(report.read_text())
        if quality["status"] != "passed":
            raise AirflowFailException(f"Spark blocked publication. See {report}")
        return str(report)

    build_snapshot()


wearable_study()

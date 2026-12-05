# Wearable Study Data Pipeline

A PySpark pipeline that turns synthetic wearable uploads into research-ready Parquet tables. The cohort report answers a question researchers can act on. Did upload coverage drop after a rollout, and which study days were affected?

`generate.py` creates reproducible enrollment records and uploads. It switches both cohorts to a new payload schema halfway through the study and independently simulates missing reports in the rollout cohort. The pipeline normalizes both formats and tracks coverage against the enrollment calendar.

## Run locally

Use Python 3.12 and Java 21. Set `JAVA_HOME` to your JDK 21 installation.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
make demo
make test
```

The first run creates `.local/input` and `.local/snapshot`. Open `quality.json` for ingestion counts and the CSV files under `coverage_alerts/` for the flagged cohort dates. Parquet tables can be queried with Spark. Use fresh directories for another run, or rerun the same inputs with a different snapshot path.

```bash
make run OUTPUT=.local/replay
make demo PARTICIPANTS=40000 INPUT=.local/scale-input OUTPUT=.local/scale-snapshot
```

## Data model

```mermaid
flowchart LR
    A[Versioned NDJSON uploads] --> B[Parse, validate, deduplicate]
    R[Enrollment Parquet] --> B
    R --> C[Expected participant days]
    B --> Q[Quarantine and quality report]
    B --> D[Accepted uploads]
    C --> E[Participant-day Parquet]
    D --> E
    E --> F[Cohort-day Spark SQL]
    F --> G[Coverage alerts CSV]
```

- **Enrollment** has one row per participant and assigns a cohort and inclusive start and exclusive end dates. The pipeline rejects an invalid or duplicate roster key before building a snapshot.
- **Uploads** are newline-delimited JSON with an event ID, participant ID, offset-aware timestamp, and version. Version 1 carries top-level steps and sleep minutes. Version 2 nests steps and sleep seconds. Spark converts timestamps to UTC study dates and standardizes sleep to minutes.
- **`accepted_upload`** contains one selected event per participant and UTC study date. Byte-identical lines count as replays. If two distinct valid lines share an event ID, both go to quarantine. For distinct IDs on the same participant-day, the latest timestamp wins, with event ID as the tie-breaker. Earlier revisions count as superseded.
- **`participant_day`** contains one row per enrolled participant per expected study day. A left join preserves missing uploads as nulls. Day-partitioned Parquet supports filtered date reads.
- **`cohort_day`** aggregates expected and reporting participants per cohort and day. Means use reporting participants. The study coverage rate uses everyone expected to report. Cells with fewer than ten expected participants are omitted. This is a reporting rule for the demo.

## Quality and incident investigation

The ingestion gate requires at least one accepted day and at most 2% quarantined lines, measured both over all input lines and over unique lines. The two denominators expose repeated malformed uploads as well as distinct rejected records. Failed runs publish the quarantine and `quality.json`, then exit with code 2. Passed runs also publish the research tables. Each local run stages its files and renames the completed directory into place on the same filesystem.

Coverage monitoring uses a separate set of study assumptions. The SQL flags any cohort-day below 85% coverage, or a drop of at least 10 percentage points against the prior seven calendar days once three baseline days exist. Coverage alerts are reported alongside the dataset so analysts can inspect a partially observed study. The thresholds and metric bounds are configurable design choices in `pipeline.py` and `sql/coverage.sql`.

To triage the sample incident, check the rejection rates in `quality.json` first. Then compare the two cohorts in `cohort_day` around August 15. Both cohorts switched payload versions, while the simulated missing uploads affected only the rollout cohort. Because coverage is based on expected participant-days, absent uploads appear in the alert even though they produce no malformed input to quarantine.

### Verified example

A local run with 40,000 synthetic participants processed 1,051,054 input lines and produced 1,120,000 participant-days. On August 15 the rollout cohort dropped from about 100% coverage to 75% (14,993 of 20,000 expected participants), while the standard cohort stayed near 100%. The pipeline flagged 14 rollout cohort-days. The ingestion gate passed with a raw rejection rate of about 0.05%.

The integration tests cover both payload versions through the generated demo, UTC date conversion, duplicate IDs, upload revisions, missing-day preservation, and blocked publication when malformed lines are repeatedly replayed. The GitHub Actions workflow runs the same `make test` entry point on pushes and pull requests.

## Airflow orchestration

The optional manual-trigger DAG runs the same Spark entry point for an existing input directory. Each DAG run gets a stable snapshot path. A task retry can reuse a previously published report. An ingestion quality failure marks the task failed and leaves the report available for investigation.

Run these commands from the project root after `make demo`, with `JAVA_HOME` set.

```bash
export WEARABLE_SPARK_SUBMIT="$PWD/.venv/bin/spark-submit"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
python3.12 -m venv .local/airflow-venv
.local/airflow-venv/bin/python -m pip install 'apache-airflow==3.1.5' \
  --constraint 'https://raw.githubusercontent.com/apache/airflow/constraints-3.1.5/constraints-3.12.txt'
export AIRFLOW_HOME="$PWD/.local/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export WEARABLE_STUDY_INPUT="$PWD/.local/input"
export WEARABLE_STUDY_OUTPUT="$PWD/.local/airflow-snapshots"
.local/airflow-venv/bin/airflow db migrate
.local/airflow-venv/bin/airflow dags test wearable_study 2025-08-29
```

## Engineering tradeoffs

This is a batch snapshot on a local filesystem, with enrollment supplied for the full study window. The pipeline uses Spark SQL expressions and windows for parsing, joining, ranking, and aggregation. The driver collects only counts by disposition. For a recurring production study, I'd track immutable input versions, define when a day is complete enough to evaluate, partition incremental jobs by date, and implement transactional publication and access controls for datasets containing participant-level records. The raw quarantine is part of the synthetic demo and would need a restricted retention policy for real study data.

## References

- [Apple Health Research Data Engineer posting](https://jobs.apple.com/en-ae/details/200694134/health-research-data-engineer)
- [Apache Spark 4.0.1 PySpark installation](https://spark.apache.org/docs/4.0.1/api/python/getting_started/install.html)
- [Apache Airflow 3.1.5 quick start](https://airflow.apache.org/docs/apache-airflow/3.1.5/start.html)

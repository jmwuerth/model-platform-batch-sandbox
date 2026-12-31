import pytest

from platform_jobs.feature_pipeline import build_spark, run_pipeline


@pytest.fixture(scope="session")
def spark():
    session = build_spark("pytest-feature-pipeline")
    yield session
    session.stop()

def test_salted_aggregation_and_poison_quarantine(spark, tmp_path):
    raw_file = tmp_path / "sample.ndjson"
    raw_file.write_text(
        '{"account_id": "A1", "event_date": "2026-12-22", "amount": 10.0}\n'
        '{"account_id": "A1", "event_date": "2026-12-22", "amount": 15.5}\n'
        '{"account_id": "A2", "event_date": "2026-12-23", "amount": -5.0}\n'
        '{bad_json}\n'
    )

    curated_dir = str(tmp_path / "curated")
    dlq_dir = str(tmp_path / "dlq")

    metrics = run_pipeline(spark, str(raw_file), curated_dir, dlq_dir)

    assert metrics == {"valid_groups": 1, "quarantined_records": 2}

    curated_rows = spark.read.parquet(curated_dir).collect()
    assert len(curated_rows) == 1
    assert curated_rows[0]["account_id"] == "A1"
    assert curated_rows[0]["tx_count"] == 2
    assert curated_rows[0]["tx_total_amount"] == 25.5

    dlq_rows = spark.read.parquet(dlq_dir).collect()
    assert len(dlq_rows) == 2

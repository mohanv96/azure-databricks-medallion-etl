"""Tests for config-driven onboarding, Spark conf mapping, and DQ rule evaluation."""

from __future__ import annotations

from pathlib import Path

import pytest

from medallion_etl.config_loader import load_pipeline_config, load_sources_config
from medallion_etl.quality import evaluate_dq_rules
from medallion_etl.spark_session import build_spark_conf_map

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_load_project_configs():
    pipe = load_pipeline_config(PROJECT_ROOT / "configs" / "pipeline_config.yml")
    assert pipe.name == "retail-medallion-etl"
    assert pipe.target_namespace == "workspace.medallion_etl"

    sources = load_sources_config(PROJECT_ROOT / "configs" / "sources.yml", only_enabled=True)
    assert len(sources) == 4
    assert {s.source_type for s in sources} == {"oracle_jdbc", "csv", "json", "parquet"}

    orders = next(s for s in sources if s.name == "adls_orders_csv")
    assert orders.resolve_adls_path(pipe.adls_base_path) == (
        "abfss://datalake@stmedallionprod.dfs.core.windows.net/medallion/landing/orders/*.csv"
    )


def test_invalid_sources_rejected(tmp_path: Path):
    bad_file = tmp_path / "bad_sources.yml"
    bad_file.write_text(
        """
sources:
  - name: "dup"
    source_type: "csv"
    bronze_table: "b1"
    silver_table: "s1"
    primary_keys: ["id"]
    watermark_column: "ts"
    path: "landing/a.csv"
  - name: "dup"
    source_type: "json"
    bronze_table: "b2"
    silver_table: "s2"
    primary_keys: ["id"]
    watermark_column: "ts"
    path: "landing/b.json"
        """.strip(),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate source name"):
        load_sources_config(bad_file)


def test_spark_aqe_conf_map():
    pipe = load_pipeline_config(PROJECT_ROOT / "configs" / "pipeline_config.yml")
    conf = build_spark_conf_map(pipe)
    assert conf["spark.sql.adaptive.enabled"] == "true"
    assert conf["spark.sql.adaptive.skewJoin.enabled"] == "true"
    assert conf["spark.sql.autoBroadcastJoinThreshold"] == str(20 * 1024 * 1024)


def test_dq_rule_evaluation_pass_and_fail():
    clean_rows = [
        {"order_id": "O1", "order_amount": 100.0},
        {"order_id": "O2", "order_amount": 250.5},
    ]
    report_ok = evaluate_dq_rules(
        table_name="silver_orders",
        rows=clean_rows,
        not_null_cols=["order_id", "order_amount"],
        unique_cols=["order_id"],
        min_values={"order_amount": 0.0},
    )
    assert report_ok.passed is True
    assert report_ok.pass_rate == 1.0

    bad_rows = [
        {"order_id": "O1", "order_amount": 100.0},
        {"order_id": "O1", "order_amount": -5.0},
        {"order_id": None, "order_amount": 20.0},
    ]
    report_bad = evaluate_dq_rules(
        table_name="silver_orders",
        rows=bad_rows,
        not_null_cols=["order_id"],
        unique_cols=["order_id"],
        min_values={"order_amount": 0.0},
    )
    assert report_bad.passed is False
    failed_rules = {c.rule_name for c in report_bad.checks if not c.passed}
    assert {"not_null:order_id", "unique:order_id", "min_value:order_amount>=0.0"} <= failed_rules

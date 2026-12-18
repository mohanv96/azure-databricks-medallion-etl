# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — Automated ETL Data Quality & Validation Gate
# MAGIC Executes post-load checks across Silver and Gold Delta tables and fails fast with a structured
# MAGIC RCA summary if any critical quality gate fails.

# COMMAND ----------
import sys
from pathlib import Path

PROJECT_ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from medallion_etl.config_loader import load_pipeline_config, load_sources_config
from medallion_etl.quality import validate_spark_table_dq

# COMMAND ----------
pipeline_cfg = load_pipeline_config(PROJECT_ROOT / "configs" / "pipeline_config.yml")
sources = load_sources_config(PROJECT_ROOT / "configs" / "sources.yml", only_enabled=True)
ns = pipeline_cfg.target_namespace

# COMMAND ----------
dq_rows = []
failures = []

for src in sources:
    silver_table = f"{ns}.{src.silver_table}"
    report = validate_spark_table_dq(
        spark,
        table_name=silver_table,
        not_null_cols=src.dq_rules.get("not_null", []),
        unique_cols=src.dq_rules.get("unique", []),
        min_values=src.dq_rules.get("min_values"),
    )
    for chk in report.checks:
        dq_rows.append((silver_table, chk.rule_name, chk.passed, chk.failed_records, chk.details))
        if not chk.passed:
            failures.append(f"{silver_table} -> {chk.rule_name}: {chk.details}")

gold_report = validate_spark_table_dq(
    spark,
    table_name=f"{ns}.gold_daily_revenue",
    not_null_cols=["order_date", "gross_revenue"],
    min_values={"gross_revenue": 0.0},
)
for chk in gold_report.checks:
    dq_rows.append((gold_report.table_name, chk.rule_name, chk.passed, chk.failed_records, chk.details))
    if not chk.passed:
        failures.append(f"{gold_report.table_name} -> {chk.rule_name}: {chk.details}")

display(
    spark.createDataFrame(
        dq_rows,
        ["table_name", "rule_name", "passed", "failed_records", "details"],
    )
)

# COMMAND ----------
if failures:
    raise RuntimeError("ETL Data Quality Gate FAILED:\n- " + "\n- ".join(failures))

print("All Silver & Gold ETL Data Quality checks PASSED.")

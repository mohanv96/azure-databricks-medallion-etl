# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver Standardization, Quarantine & Delta Lake MERGE
# MAGIC Deduplicates Bronze records by primary key + watermark, routes DQ-failing records to a quarantine table,
# MAGIC and performs idempotent Delta Lake `MERGE INTO` incremental upserts into Silver tables.

# COMMAND ----------
import sys
from pathlib import Path

PROJECT_ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from medallion_etl.config_loader import load_pipeline_config, load_sources_config
from medallion_etl.delta_ops import execute_delta_merge
from medallion_etl.spark_session import configure_spark
from medallion_etl.transformations import deduplicate_by_watermark, split_valid_and_quarantine

# COMMAND ----------
pipeline_cfg = load_pipeline_config(PROJECT_ROOT / "configs" / "pipeline_config.yml")
sources = load_sources_config(PROJECT_ROOT / "configs" / "sources.yml", only_enabled=True)
configure_spark(spark, pipeline_cfg)

# COMMAND ----------
merge_results = []

for src in sources:
    bronze_table = f"{pipeline_cfg.target_namespace}.{src.bronze_table}"
    silver_table = f"{pipeline_cfg.target_namespace}.{src.silver_table}"
    quarantine_table = f"{pipeline_cfg.target_namespace}.quarantine_{src.name}"

    bronze_df = spark.table(bronze_table)
    deduped_df = deduplicate_by_watermark(
        bronze_df,
        primary_keys=src.primary_keys,
        watermark_column=src.watermark_column,
    )
    valid_df, quarantine_df = split_valid_and_quarantine(deduped_df, src.dq_rules)

    quarantine_count = quarantine_df.count()
    if quarantine_count > 0:
        quarantine_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
            quarantine_table
        )
        print(f"[QUARANTINE] {src.name}: routed {quarantine_count} bad record(s) to {quarantine_table}")

    action = execute_delta_merge(
        spark,
        source_df=valid_df,
        target_table=silver_table,
        primary_keys=src.primary_keys,
        watermark_column=src.watermark_column,
        partition_by=src.partition_by,
    )
    silver_count = spark.table(silver_table).count()
    merge_results.append((src.name, silver_table, action, silver_count, quarantine_count))
    print(f"[SILVER] {silver_table}: {action} (valid_total={silver_count}, quarantined={quarantine_count})")

# COMMAND ----------
display(
    spark.createDataFrame(
        merge_results,
        ["source_name", "silver_table", "merge_action", "silver_row_count", "quarantined_rows"],
    )
)

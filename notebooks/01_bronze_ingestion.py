# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze Ingestion (Multi-Source Config-Driven)
# MAGIC Reads enabled sources from `configs/sources.yml` (Oracle JDBC, ADLS Gen2 CSV/JSON/Parquet, or demo mode)
# MAGIC and lands raw records with ingestion metadata into Bronze Delta tables.

# COMMAND ----------
import sys
from pathlib import Path

PROJECT_ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from medallion_etl.config_loader import load_pipeline_config, load_sources_config
from medallion_etl.ingestion import read_source_dataframe
from medallion_etl.spark_session import configure_spark

# COMMAND ----------
pipeline_cfg = load_pipeline_config(PROJECT_ROOT / "configs" / "pipeline_config.yml")
sources = load_sources_config(PROJECT_ROOT / "configs" / "sources.yml", only_enabled=True)

configure_spark(spark, pipeline_cfg)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {pipeline_cfg.target_namespace}")

# COMMAND ----------
ingestion_summary = []

for src in sources:
    target_table = f"{pipeline_cfg.target_namespace}.{src.bronze_table}"
    df = read_source_dataframe(
        spark,
        src,
        pipeline_cfg,
        dbutils=globals().get("dbutils"),
    )
    writer = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if src.partition_by:
        writer = writer.partitionBy(*src.partition_by)
    writer.saveAsTable(target_table)

    row_count = spark.table(target_table).count()
    ingestion_summary.append((src.name, src.source_type, target_table, row_count))
    print(f"[BRONZE] {src.name} ({src.source_type}) -> {target_table}: {row_count} rows")

# COMMAND ----------
summary_df = spark.createDataFrame(
    ingestion_summary,
    ["source_name", "source_type", "bronze_table", "row_count"],
)
display(summary_df)

# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold Analytical Marts & Spark Performance Optimization
# MAGIC Joins Silver fact & dimension Delta tables using broadcast joins, AQE, partition pruning,
# MAGIC and writes optimized Gold Delta tables.

# COMMAND ----------
import sys
from pathlib import Path

PROJECT_ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from medallion_etl.config_loader import load_pipeline_config
from medallion_etl.delta_ops import optimize_delta_table
from medallion_etl.performance import apply_partition_pruning, safe_cache
from medallion_etl.spark_session import configure_spark
from medallion_etl.transformations import build_gold_revenue_by_country_category

# COMMAND ----------
pipeline_cfg = load_pipeline_config(PROJECT_ROOT / "configs" / "pipeline_config.yml")
configure_spark(spark, pipeline_cfg)
ns = pipeline_cfg.target_namespace

# COMMAND ----------
orders_df = apply_partition_pruning(
    spark.table(f"{ns}.silver_orders"),
    partition_col="order_date",
    start_value="2026-01-01",
)
customers_df, cust_cached = safe_cache(spark.table(f"{ns}.silver_customers"))
products_df, prod_cached = safe_cache(spark.table(f"{ns}.silver_products"))

gold_revenue_df = build_gold_revenue_by_country_category(
    orders_df=orders_df,
    customers_df=customers_df,
    products_df=products_df,
)

gold_table = f"{ns}.gold_daily_revenue"
(
    gold_revenue_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("order_date")
    .saveAsTable(gold_table)
)

try:
    optimize_delta_table(spark, gold_table, zorder_cols=["country", "category"])
except Exception as exc:
    print(f"[INFO] OPTIMIZE skipped/managed automatically on Serverless: {exc}")

if cust_cached:
    customers_df.unpersist()
if prod_cached:
    products_df.unpersist()

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {gold_table} ORDER BY order_date DESC, gross_revenue DESC"))

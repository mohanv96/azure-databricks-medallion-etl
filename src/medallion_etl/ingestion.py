"""Config-driven multi-source ingestion (Oracle JDBC, ADLS Gen2 CSV/JSON/Parquet, and demo datasets)."""

from __future__ import annotations

from typing import Any

from .config_loader import PipelineConfig, SourceConfig


def _build_demo_records(source_name: str) -> list[dict[str, Any]]:
    """Deterministic multi-source sample datasets for Databricks Serverless & local runs."""
    datasets: dict[str, list[dict[str, Any]]] = {
        "oracle_customers": [
            {
                "customer_id": "CUST-1001",
                "full_name": "Ananya Sharma",
                "email": "ananya.sharma@example.com",
                "country": "IN",
                "segment": "Enterprise",
                "updated_at": "2026-12-18T08:00:00Z",
            },
            {
                "customer_id": "CUST-1002",
                "full_name": "Liam Carter",
                "email": "liam.carter@example.com",
                "country": "US",
                "segment": "Growth",
                "updated_at": "2026-12-18T08:15:00Z",
            },
            {
                "customer_id": "CUST-1003",
                "full_name": "Priya Nair",
                "email": "priya.nair@example.com",
                "country": "IN",
                "segment": "SMB",
                "updated_at": "2026-12-18T08:30:00Z",
            },
        ],
        "adls_orders_csv": [
            {
                "order_id": "ORD-9001",
                "customer_id": "CUST-1001",
                "product_id": "PROD-01",
                "quantity": 2,
                "order_amount": 499.50,
                "order_status": "COMPLETED",
                "order_date": "2026-12-17",
                "order_timestamp": "2026-12-17T10:12:00Z",
            },
            {
                "order_id": "ORD-9002",
                "customer_id": "CUST-1002",
                "product_id": "PROD-02",
                "quantity": 1,
                "order_amount": 1299.00,
                "order_status": "COMPLETED",
                "order_date": "2026-12-18",
                "order_timestamp": "2026-12-18T09:05:00Z",
            },
            {
                "order_id": "ORD-9003",
                "customer_id": "CUST-1003",
                "product_id": "PROD-03",
                "quantity": 3,
                "order_amount": 149.97,
                "order_status": "PROCESSING",
                "order_date": "2026-12-18",
                "order_timestamp": "2026-12-18T09:40:00Z",
            },
            # Intentional duplicate + bad record to demonstrate deduplication & quarantine
            {
                "order_id": "ORD-9002",
                "customer_id": "CUST-1002",
                "product_id": "PROD-02",
                "quantity": 1,
                "order_amount": 1299.00,
                "order_status": "COMPLETED",
                "order_date": "2026-12-18",
                "order_timestamp": "2026-12-18T09:05:00Z",
            },
            {
                "order_id": "ORD-BAD-1",
                "customer_id": "CUST-1003",
                "product_id": "PROD-01",
                "quantity": 1,
                "order_amount": -25.00,
                "order_status": "INVALID",
                "order_date": "2026-12-18",
                "order_timestamp": "2026-12-18T09:50:00Z",
            },
        ],
        "adls_order_events_json": [
            {
                "event_id": "EVT-501",
                "order_id": "ORD-9001",
                "event_type": "PAYMENT_CAPTURED",
                "channel": "WEB",
                "event_date": "2026-12-17",
                "event_ts": "2026-12-17T10:12:30Z",
            },
            {
                "event_id": "EVT-502",
                "order_id": "ORD-9002",
                "event_type": "SHIPPED",
                "channel": "MOBILE",
                "event_date": "2026-12-18",
                "event_ts": "2026-12-18T09:20:00Z",
            },
            {
                "event_id": "EVT-503",
                "order_id": "ORD-9003",
                "event_type": "ORDER_CREATED",
                "channel": "API",
                "event_date": "2026-12-18",
                "event_ts": "2026-12-18T09:40:10Z",
            },
        ],
        "adls_products_parquet": [
            {
                "product_id": "PROD-01",
                "sku": "CLD-GW-100",
                "product_name": "Cloud Gateway License",
                "category": "Infrastructure",
                "unit_price": 249.75,
                "updated_at": "2026-12-16T12:00:00Z",
            },
            {
                "product_id": "PROD-02",
                "sku": "ANL-PRO-200",
                "product_name": "Analytics Pro Suite",
                "category": "Analytics",
                "unit_price": 1299.00,
                "updated_at": "2026-12-16T12:00:00Z",
            },
            {
                "product_id": "PROD-03",
                "sku": "SEC-ADD-050",
                "product_name": "Data Governance Add-on",
                "category": "Security",
                "unit_price": 49.99,
                "updated_at": "2026-12-16T12:00:00Z",
            },
        ],
    }
    if source_name not in datasets:
        raise ValueError(f"No demo dataset defined for source '{source_name}'.")
    return datasets[source_name]


def read_source_dataframe(
    spark: Any,
    source: SourceConfig,
    pipeline_cfg: PipelineConfig,
    *,
    dbutils: Any = None,
) -> Any:
    """Read a configured source from Oracle JDBC, ADLS Gen2 files, or demo datasets."""
    from pyspark.sql import functions as F

    if pipeline_cfg.storage_mode == "demo":
        rows = _build_demo_records(source.name)
        df = spark.createDataFrame(rows)
    elif source.source_type == "oracle_jdbc":
        if dbutils is None:
            raise RuntimeError("dbutils is required to fetch Oracle JDBC credentials from Secret Scope.")
        jdbc_cfg = source.jdbc
        jdbc_url = dbutils.secrets.get(
            scope=jdbc_cfg["url_secret_scope"],
            key=jdbc_cfg["url_secret_key"],
        )
        reader = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", jdbc_cfg["table"])
            .option("driver", "oracle.jdbc.driver.OracleDriver")
            .option("fetchsize", str(jdbc_cfg.get("fetch_size", 10000)))
        )
        if jdbc_cfg.get("num_partitions"):
            reader = reader.option("numPartitions", str(jdbc_cfg["num_partitions"]))
        df = reader.load()
    else:
        resolved_path = source.resolve_adls_path(pipeline_cfg.adls_base_path)
        reader = spark.read.format(source.source_type)
        for opt_k, opt_v in source.options.items():
            reader = reader.option(opt_k, opt_v)
        df = reader.load(resolved_path)

    return (
        df.withColumn("_source_name", F.lit(source.name))
        .withColumn("_source_type", F.lit(source.source_type))
        .withColumn("_ingested_at", F.current_timestamp())
    )

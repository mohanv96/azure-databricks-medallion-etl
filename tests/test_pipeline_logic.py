"""Tests for Delta Lake MERGE SQL generation and demo ingestion datasets."""

from __future__ import annotations

import pytest

from medallion_etl.delta_ops import build_merge_sql
from medallion_etl.ingestion import _build_demo_records


def test_build_merge_sql_with_watermark():
    sql = build_merge_sql(
        target_table="workspace.medallion_etl.silver_orders",
        source_view="tmp_merge_orders",
        primary_keys=["order_id"],
        columns=["order_id", "customer_id", "order_amount", "order_timestamp"],
        watermark_column="order_timestamp",
    )
    assert "MERGE INTO workspace.medallion_etl.silver_orders AS target" in sql
    assert "ON target.order_id = source.order_id" in sql
    assert "source.order_timestamp >= target.order_timestamp" in sql
    assert "target.order_amount = source.order_amount" in sql
    assert "INSERT (order_id, customer_id, order_amount, order_timestamp)" in sql


def test_build_merge_sql_requires_primary_keys():
    with pytest.raises(ValueError, match="primary_keys"):
        build_merge_sql(
            target_table="t",
            source_view="s",
            primary_keys=[],
            columns=["a"],
        )


def test_demo_datasets_cover_all_sources():
    customers = _build_demo_records("oracle_customers")
    orders = _build_demo_records("adls_orders_csv")
    events = _build_demo_records("adls_order_events_json")
    products = _build_demo_records("adls_products_parquet")

    assert len(customers) == 3
    assert len(orders) == 5  # includes 1 duplicate + 1 negative amount for Silver DQ tests
    assert len(events) == 3
    assert len(products) == 3

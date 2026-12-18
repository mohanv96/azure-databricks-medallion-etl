# Azure Databricks & PySpark Medallion ETL Pipeline

An end-to-end, configuration-driven Data Engineering solution implementing the **Medallion Architecture (Bronze, Silver, Gold)** with **Delta Lake**, **PySpark**, **Spark SQL**, and **Databricks Workflows / Asset Bundles**.

## Architecture Overview

```text
  [Oracle JDBC] ──┐
  [ADLS CSV]    ──┼──► 01_bronze_ingestion ──► [Bronze Delta Tables]
  [ADLS JSON]   ──┤                                    │
  [ADLS Parquet]──┘                                    ▼
                                          02_silver_merge_transform
                                           ├──► [Quarantine Delta Tables] (bad DQ rows)
                                           └──► [Silver Delta Tables] (DEDUP + MERGE INTO)
                                                       │
                                                       ▼
                                          03_gold_analytics_optimize
                                           └──► [Gold Delta Marts] (Broadcast Join + AQE + ZORDER)
                                                       │
                                                       ▼
                                          04_etl_data_quality_gate
                                           └──► Automated Pass/Fail Gate + RCA Summary
```

## Key Capabilities

- **Config-Driven Onboarding**: Add new Oracle JDBC or ADLS Gen2 (`csv`, `json`, `parquet`) sources solely in `configs/sources.yml` without duplicating notebook code.
- **Medallion Architecture with Delta Lake**:
  - **Bronze**: Raw ingestion with `_source_name`, `_source_type`, and `_ingested_at` audit columns.
  - **Silver**: Window-based deduplication by `primary_keys` + `watermark_column`, bad-record quarantine routing, and idempotent Delta Lake `MERGE INTO` upserts.
  - **Gold**: Star-schema enrichment and daily revenue KPIs (`gold_daily_revenue`).
- **Spark Performance Optimization**:
  - Adaptive Query Execution (`spark.sql.adaptive.enabled`), skew join handling, and dynamic partition coalescing.
  - Broadcast hash joins for dimension lookups (`broadcast_lookup_join`), partition pruning (`apply_partition_pruning`), Delta `OPTIMIZE` / `ZORDER`, and Spark-Connect-safe caching (`safe_cache`).
- **Reliability, Testing & Agile Governance**:
  - Automated post-load DQ gates in `04_etl_data_quality_gate.py`.
  - Pytest unit & integration suite in `tests/`.
  - Operational docs in `docs/ETL_TEST_PLAN.md`, `docs/RUNBOOK_RCA.md`, and `docs/AGILE_DELIVERY.md`.

## Quick Start (Local Tests)

```bash
uv sync
uv run pytest -v
```

## Deploy & Run on Databricks

```bash
databricks auth login --host https://dbc-a0529e2f-f206.cloud.databricks.com
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run retail_medallion_etl_job -t dev
```

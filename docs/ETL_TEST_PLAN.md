# ETL Test Plan & Validation Matrix

## 1. Test Scope
Validates end-to-end data integrity across configuration parsing, Bronze ingestion, Silver deduplication & `MERGE`, Gold aggregations, and automated Data Quality gates.

## 2. Test Execution Matrix

| ID | Layer | Test Case | Expected Outcome | Owner |
|---|---|---|---|---|
| TC-01 | Config | Load valid/invalid `sources.yml` | Valid sources parse; duplicate names or missing PKs fail fast | DE |
| TC-02 | Bronze | Multi-source read (Oracle, CSV, JSON, Parquet) | Audit columns (`_source_name`, `_ingested_at`) populated | DE |
| TC-03 | Silver | Duplicate order IDs in same batch | Latest record by watermark retained; 1 row per PK | DE / QA |
| TC-04 | Silver | Negative `order_amount` (`ORD-BAD-1`) | Routed to `quarantine_adls_orders_csv`; excluded from Silver | QA |
| TC-05 | Silver | Delta `MERGE INTO` idempotency | Re-running batch produces zero duplicate PKs | DE |
| TC-06 | Gold | Broadcast join & revenue aggregation | `gross_revenue` matches reconciled Silver totals | QA / BA |
| TC-07 | DQ Gate | Post-load null/uniqueness/range checks | Pipeline passes with 100% gate compliance or raises RCA error | QA |

## 3. Sign-Off Criteria
- 100% automated `pytest` unit tests passing in CI.
- Zero critical/blocker defects open in Silver/Gold reconciliation.
- Successful Databricks Workflow run across all 4 tasks (`bronze_ingestion` -> `silver_merge_transform` -> `gold_analytics_optimize` -> `etl_data_quality_gate`).

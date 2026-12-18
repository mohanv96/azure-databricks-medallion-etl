# ETL Troubleshooting Runbook & Root Cause Analysis (RCA)

## Common Failure Modes & Preventive Measures

| Symptom | Root Cause | Immediate Remediation | Preventive Measure |
|---|---|---|---|
| `AnalysisException: Column not found` | Upstream schema drift in CSV/JSON landing file | Inspect schema diff in Bronze vs `sources.yml`; enable `mergeSchema` if additive | Enforce contract validation in `sources.yml` & quarantine malformed records |
| OOM / Executor Shuffle Spill | Skewed join key or missing broadcast hint on dim table | Enable AQE skew join (`spark.sql.adaptive.skewJoin.enabled=true`) and `F.broadcast()` | Configured globally in `pipeline_config.yml` and `performance.py` |
| Small-file degradation | High-frequency writes creating thousands of tiny Parquet parts | Run `OPTIMIZE <table> ZORDER BY (...)` | Enable `delta_optimize_write` & `delta_auto_optimize` |
| Duplicate rows in Silver | Re-run of overlapping incremental batch without idempotent upsert | Deduplicate via `ROW_NUMBER()` and use `MERGE INTO` | Standardized in `deduplicate_by_watermark` + `execute_delta_merge` |
| Spark Connect cache error | `df.cache()` invoked on Serverless Spark Connect | Replace direct `.cache()` calls with `safe_cache()` | Implemented in `medallion_etl.performance.safe_cache` |

## RCA Incident Template
1. **Incident Summary & Job Run ID**:
2. **Impact (Tables / Downstream Gold Consumers)**:
3. **Timeline (Detection -> Mitigation -> Resolution)**:
4. **5-Whys Root Cause**:
5. **Preventive Action Items & Owners**:

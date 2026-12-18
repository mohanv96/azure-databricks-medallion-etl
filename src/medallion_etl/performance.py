"""Spark performance optimization helpers (broadcast joins, pruning, partitioning, caching)."""

from __future__ import annotations

from typing import Any

from .spark_session import is_spark_connect


def broadcast_lookup_join(
    fact_df: Any,
    dim_df: Any,
    join_expr: Any,
    how: str = "left",
) -> Any:
    """Perform a broadcast hash join with a small dimension DataFrame."""
    from pyspark.sql import functions as F

    return fact_df.join(F.broadcast(dim_df), join_expr, how=how)


def apply_partition_pruning(
    df: Any,
    partition_col: str,
    start_value: str | None = None,
    end_value: str | None = None,
) -> Any:
    """Push partition-column predicates down before transformations to prune scanned files."""
    from pyspark.sql import functions as F

    filtered = df
    if start_value is not None:
        filtered = filtered.filter(F.col(partition_col) >= F.lit(start_value))
    if end_value is not None:
        filtered = filtered.filter(F.col(partition_col) <= F.lit(end_value))
    return filtered


def safe_cache(df: Any) -> tuple[Any, bool]:
    """Cache a DataFrame on classic Spark; no-op cleanly on Spark Connect / Serverless."""
    if is_spark_connect(df.sparkSession):
        return df, False
    try:
        return df.cache(), True
    except Exception:
        return df, False


def optimize_output_partitioning(
    df: Any,
    partition_cols: tuple[str, ...] | list[str] = (),
    target_partitions: int | None = None,
) -> Any:
    """Repartition DataFrame cleanly to avoid small-file proliferation."""
    if partition_cols:
        return df.repartition(*partition_cols)
    if target_partitions and target_partitions > 0:
        return df.coalesce(target_partitions)
    return df

"""Silver deduplication/quarantine and Gold star-schema & KPI transformations."""

from __future__ import annotations

from typing import Any, Sequence

from .performance import broadcast_lookup_join


def deduplicate_by_watermark(
    df: Any,
    primary_keys: Sequence[str],
    watermark_column: str,
) -> Any:
    """Keep the latest record per primary key ordered by watermark descending."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window_spec = Window.partitionBy(*[F.col(pk) for pk in primary_keys]).orderBy(
        F.col(watermark_column).desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def split_valid_and_quarantine(
    df: Any,
    dq_rules: dict[str, Any],
) -> tuple[Any, Any]:
    """Split records into valid Silver rows and quarantined rows with failure reasons."""
    from pyspark.sql import functions as F

    conditions: list[Any] = []
    for col_name in dq_rules.get("not_null", []):
        conditions.append(
            F.when(F.col(col_name).isNull(), F.lit(f"NULL:{col_name}"))
        )
    for col_name, min_val in (dq_rules.get("min_values") or {}).items():
        conditions.append(
            F.when(F.col(col_name) < F.lit(min_val), F.lit(f"MIN_VIOLATION:{col_name}<{min_val}"))
        )

    if not conditions:
        empty_quarantine = df.limit(0).withColumn("_dq_errors", F.lit(""))
        return df, empty_quarantine

    error_array = F.array_compact(F.array(*conditions))
    annotated = df.withColumn("_dq_errors", F.concat_ws("; ", error_array))
    valid_df = annotated.filter(F.col("_dq_errors") == "").drop("_dq_errors")
    quarantine_df = annotated.filter(F.col("_dq_errors") != "")
    return valid_df, quarantine_df


def build_gold_revenue_by_country_category(
    orders_df: Any,
    customers_df: Any,
    products_df: Any,
) -> Any:
    """Build Gold daily revenue mart using broadcast joins against customer & product dims."""
    from pyspark.sql import functions as F

    valid_orders = orders_df.filter(F.col("order_status") != "CANCELLED")
    enriched = broadcast_lookup_join(
        valid_orders,
        customers_df.select("customer_id", "country", "segment"),
        valid_orders["customer_id"] == customers_df["customer_id"],
        how="left",
    ).drop(customers_df["customer_id"])

    enriched = broadcast_lookup_join(
        enriched,
        products_df.select("product_id", "category", "product_name"),
        enriched["product_id"] == products_df["product_id"],
        how="left",
    ).drop(products_df["product_id"])

    return (
        enriched.groupBy("order_date", "country", "segment", "category")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("order_amount"), 2).alias("gross_revenue"),
            F.round(F.avg("order_amount"), 2).alias("avg_order_value"),
        )
        .withColumn("_gold_refreshed_at", F.current_timestamp())
    )

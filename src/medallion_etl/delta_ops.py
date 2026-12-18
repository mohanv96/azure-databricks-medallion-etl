"""Delta Lake MERGE SQL builder and table optimization helpers."""

from __future__ import annotations

from typing import Any, Sequence


def build_merge_sql(
    *,
    target_table: str,
    source_view: str,
    primary_keys: Sequence[str],
    columns: Sequence[str],
    watermark_column: str | None = None,
) -> str:
    """Build an idempotent Delta Lake MERGE INTO statement for incremental upserts."""
    if not primary_keys:
        raise ValueError("primary_keys must not be empty for MERGE.")
    if not columns:
        raise ValueError("columns must not be empty for MERGE.")

    join_condition = " AND ".join(f"target.{pk} = source.{pk}" for pk in primary_keys)
    non_pk_cols = [col for col in columns if col not in set(primary_keys)]

    watermark_guard = ""
    if watermark_column:
        watermark_guard = (
            f" AND (target.{watermark_column} IS NULL "
            f"OR source.{watermark_column} >= target.{watermark_column})"
        )

    update_clause = (
        "UPDATE SET " + ", ".join(f"target.{col} = source.{col}" for col in non_pk_cols)
        if non_pk_cols
        else "UPDATE SET *"
    )
    insert_cols = ", ".join(columns)
    insert_vals = ", ".join(f"source.{col}" for col in columns)

    return f"""
    MERGE INTO {target_table} AS target
    USING {source_view} AS source
    ON {join_condition}
    WHEN MATCHED{watermark_guard} THEN
        {update_clause}
    WHEN NOT MATCHED THEN
        INSERT ({insert_cols})
        VALUES ({insert_vals})
    """.strip()


def execute_delta_merge(
    spark: Any,
    *,
    source_df: Any,
    target_table: str,
    primary_keys: Sequence[str],
    watermark_column: str | None = None,
    partition_by: Sequence[str] = (),
) -> str:
    """Create the target Delta table on first run or execute an incremental MERGE."""
    if not spark.catalog.tableExists(target_table):
        writer = source_df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.saveAsTable(target_table)
        return "created"

    temp_view = f"tmp_merge_{target_table.replace('.', '_')}"
    source_df.createOrReplaceTempView(temp_view)
    merge_sql = build_merge_sql(
        target_table=target_table,
        source_view=temp_view,
        primary_keys=primary_keys,
        columns=source_df.columns,
        watermark_column=watermark_column,
    )
    spark.sql(merge_sql)
    return "merged"


def optimize_delta_table(spark: Any, table_name: str, zorder_cols: Sequence[str] = ()) -> None:
    """Run Delta OPTIMIZE (and optional ZORDER) to compact small files."""
    sql = f"OPTIMIZE {table_name}"
    if zorder_cols:
        sql += f" ZORDER BY ({', '.join(zorder_cols)})"
    spark.sql(sql)

"""Automated Data Quality (DQ) validation engine and pass-rate gates."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence


@dataclass(frozen=True)
class DataQualityCheckResult:
    rule_name: str
    passed: bool
    failed_records: int
    total_records: int
    details: str


@dataclass(frozen=True)
class DataQualityReport:
    table_name: str
    total_records: int
    checks: list[DataQualityCheckResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(check.passed for check in self.checks)

    @property
    def pass_rate(self) -> float:
        if self.total_records == 0:
            return 1.0 if self.passed else 0.0
        max_failures = max((c.failed_records for c in self.checks), default=0)
        return round(max(0.0, 1.0 - (max_failures / self.total_records)), 4)


def evaluate_dq_rules(
    *,
    table_name: str,
    rows: Sequence[dict[str, Any]],
    not_null_cols: Sequence[str] = (),
    unique_cols: Sequence[str] = (),
    min_values: dict[str, float] | None = None,
    min_row_count: int = 1,
) -> DataQualityReport:
    """Evaluate DQ rules over a record collection (used by unit tests & Spark collect summaries)."""
    total = len(rows)
    checks: list[DataQualityCheckResult] = [
        DataQualityCheckResult(
            rule_name="min_row_count",
            passed=total >= min_row_count,
            failed_records=0 if total >= min_row_count else min_row_count,
            total_records=total,
            details=f"Observed {total} rows (minimum {min_row_count})",
        )
    ]

    for col in not_null_cols:
        null_count = sum(1 for r in rows if r.get(col) is None or str(r.get(col)).strip() == "")
        checks.append(
            DataQualityCheckResult(
                rule_name=f"not_null:{col}",
                passed=null_count == 0,
                failed_records=null_count,
                total_records=total,
                details=f"{null_count} null/blank values in '{col}'",
            )
        )

    for col in unique_cols:
        seen: set[Any] = set()
        dupes = 0
        for r in rows:
            val = r.get(col)
            if val in seen:
                dupes += 1
            else:
                seen.add(val)
        checks.append(
            DataQualityCheckResult(
                rule_name=f"unique:{col}",
                passed=dupes == 0,
                failed_records=dupes,
                total_records=total,
                details=f"{dupes} duplicate values in '{col}'",
            )
        )

    for col, threshold in (min_values or {}).items():
        below = sum(
            1 for r in rows if r.get(col) is None or float(r[col]) < float(threshold)
        )
        checks.append(
            DataQualityCheckResult(
                rule_name=f"min_value:{col}>={threshold}",
                passed=below == 0,
                failed_records=below,
                total_records=total,
                details=f"{below} rows below {threshold} in '{col}'",
            )
        )

    return DataQualityReport(table_name=table_name, total_records=total, checks=checks)


def validate_spark_table_dq(
    spark: Any,
    *,
    table_name: str,
    not_null_cols: Sequence[str] = (),
    unique_cols: Sequence[str] = (),
    min_values: dict[str, float] | None = None,
) -> DataQualityReport:
    """Evaluate DQ gates directly inside Spark SQL without pulling full tables to the driver."""
    from pyspark.sql import functions as F

    df = spark.table(table_name)
    total = df.count()
    checks: list[DataQualityCheckResult] = [
        DataQualityCheckResult(
            rule_name="min_row_count",
            passed=total >= 1,
            failed_records=0 if total >= 1 else 1,
            total_records=total,
            details=f"Observed {total} rows",
        )
    ]

    for col in not_null_cols:
        null_count = df.filter(F.col(col).isNull()).count()
        checks.append(
            DataQualityCheckResult(
                rule_name=f"not_null:{col}",
                passed=null_count == 0,
                failed_records=null_count,
                total_records=total,
                details=f"{null_count} nulls in '{col}'",
            )
        )

    for col in unique_cols:
        dupes = df.groupBy(col).count().filter(F.col("count") > 1).count()
        checks.append(
            DataQualityCheckResult(
                rule_name=f"unique:{col}",
                passed=dupes == 0,
                failed_records=dupes,
                total_records=total,
                details=f"{dupes} duplicate keys in '{col}'",
            )
        )

    for col, threshold in (min_values or {}).items():
        below = df.filter(F.col(col) < F.lit(threshold)).count()
        checks.append(
            DataQualityCheckResult(
                rule_name=f"min_value:{col}>={threshold}",
                passed=below == 0,
                failed_records=below,
                total_records=total,
                details=f"{below} rows below {threshold} in '{col}'",
            )
        )

    return DataQualityReport(table_name=table_name, total_records=total, checks=checks)

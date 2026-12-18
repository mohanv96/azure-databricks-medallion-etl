"""SparkSession helpers with AQE, Delta Lake, and Serverless/Spark-Connect safety."""

from __future__ import annotations

from typing import Any

from .config_loader import PipelineConfig


def build_spark_conf_map(config: PipelineConfig) -> dict[str, str]:
    """Translate pipeline Spark settings into Spark configuration key-value pairs."""
    spark_cfg = config.spark
    broadcast_bytes = int(spark_cfg.get("auto_broadcast_join_threshold_mb", 20)) * 1024 * 1024
    conf = {
        "spark.sql.adaptive.enabled": str(spark_cfg.get("adaptive_query_execution", True)).lower(),
        "spark.sql.adaptive.coalescePartitions.enabled": str(
            spark_cfg.get("coalesce_partitions", True)
        ).lower(),
        "spark.sql.adaptive.skewJoin.enabled": str(
            spark_cfg.get("skew_join_enabled", True)
        ).lower(),
        "spark.sql.autoBroadcastJoinThreshold": str(broadcast_bytes),
        "spark.databricks.delta.optimizeWrite.enabled": str(
            spark_cfg.get("delta_optimize_write", True)
        ).lower(),
        "spark.databricks.delta.autoCompact.enabled": str(
            spark_cfg.get("delta_auto_optimize", True)
        ).lower(),
    }
    shuffle = spark_cfg.get("shuffle_partitions")
    if shuffle is not None:
        conf["spark.sql.shuffle.partitions"] = str(shuffle)
    return conf


def is_spark_connect(spark: Any) -> bool:
    """Detect whether the active SparkSession is backed by Spark Connect (e.g., Serverless)."""
    cls_name = type(spark).__module__ + "." + type(spark).__name__
    return "connect" in cls_name.lower()


def configure_spark(spark: Any, config: PipelineConfig) -> Any:
    """Apply runtime Spark performance settings safely across Classic and Serverless Spark."""
    for key, value in build_spark_conf_map(config).items():
        try:
            spark.conf.set(key, value)
        except Exception:
            # Serverless/Spark Connect restricts certain low-level configs managed by Databricks.
            continue
    return spark

"""Configuration loader and schema validator for pipeline and source onboarding."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

VALID_SOURCE_TYPES = frozenset({"oracle_jdbc", "csv", "json", "parquet"})
VALID_STORAGE_MODES = frozenset({"demo", "adls_gen2"})


@dataclass(frozen=True)
class PipelineConfig:
    name: str
    environment: str
    catalog: str
    schema: str
    storage_mode: str
    adls_base_path: str
    spark: dict[str, Any] = field(default_factory=dict)
    reliability: dict[str, Any] = field(default_factory=dict)

    @property
    def target_namespace(self) -> str:
        return f"{self.catalog}.{self.schema}"


@dataclass(frozen=True)
class SourceConfig:
    name: str
    source_type: str
    enabled: bool
    bronze_table: str
    silver_table: str
    primary_keys: tuple[str, ...]
    watermark_column: str
    partition_by: tuple[str, ...] = ()
    path: str | None = None
    options: dict[str, str] = field(default_factory=dict)
    jdbc: dict[str, Any] = field(default_factory=dict)
    dq_rules: dict[str, Any] = field(default_factory=dict)

    def resolve_adls_path(self, base_path: str) -> str:
        """Resolve a relative landing path against an ADLS Gen2 base URI."""
        if not self.path:
            raise ValueError(f"Source '{self.name}' does not define a file path.")
        if self.path.startswith(("abfss://", "dbfs:/", "/Volumes/", "s3://")):
            return self.path
        return f"{base_path.rstrip('/')}/{self.path.lstrip('/')}"


def _read_yaml(file_path: str | Path) -> dict[str, Any]:
    path = Path(file_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping at root of {path}")
    return data


def load_pipeline_config(file_path: str | Path) -> PipelineConfig:
    """Load and validate pipeline_config.yml."""
    raw = _read_yaml(file_path)
    pipe = raw.get("pipeline")
    if not isinstance(pipe, dict):
        raise ValueError("Missing 'pipeline' section in pipeline config.")

    storage_mode = str(pipe.get("storage_mode", "demo")).strip()
    if storage_mode not in VALID_STORAGE_MODES:
        raise ValueError(
            f"Invalid storage_mode '{storage_mode}'. Expected one of {sorted(VALID_STORAGE_MODES)}."
        )

    return PipelineConfig(
        name=str(pipe["name"]),
        environment=str(pipe.get("environment", "dev")),
        catalog=str(pipe.get("catalog", "workspace")),
        schema=str(pipe.get("schema", "medallion_etl")),
        storage_mode=storage_mode,
        adls_base_path=str(pipe.get("adls_base_path", "")),
        spark=dict(raw.get("spark", {})),
        reliability=dict(raw.get("reliability", {})),
    )


def load_sources_config(file_path: str | Path, *, only_enabled: bool = False) -> list[SourceConfig]:
    """Load and validate config-driven source onboarding definitions."""
    raw = _read_yaml(file_path)
    entries = raw.get("sources")
    if not isinstance(entries, list) or not entries:
        raise ValueError("Missing or empty 'sources' list in sources config.")

    seen_names: set[str] = set()
    parsed: list[SourceConfig] = []

    for idx, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise ValueError(f"Source entry #{idx} must be a mapping.")

        name = str(entry.get("name", "")).strip()
        if not name:
            raise ValueError(f"Source entry #{idx} is missing a non-empty 'name'.")
        if name in seen_names:
            raise ValueError(f"Duplicate source name '{name}' in {file_path}.")
        seen_names.add(name)

        source_type = str(entry.get("source_type", "")).strip()
        if source_type not in VALID_SOURCE_TYPES:
            raise ValueError(
                f"Source '{name}' has unsupported source_type '{source_type}'. "
                f"Expected one of {sorted(VALID_SOURCE_TYPES)}."
            )

        pks = tuple(str(pk).strip() for pk in entry.get("primary_keys", []) if str(pk).strip())
        if not pks:
            raise ValueError(f"Source '{name}' must define at least one primary_key.")

        if source_type == "oracle_jdbc" and not entry.get("jdbc"):
            raise ValueError(f"Oracle source '{name}' requires a 'jdbc' block.")
        if source_type in {"csv", "json", "parquet"} and not entry.get("path"):
            raise ValueError(f"File source '{name}' requires a 'path'.")

        cfg = SourceConfig(
            name=name,
            source_type=source_type,
            enabled=bool(entry.get("enabled", True)),
            bronze_table=str(entry["bronze_table"]),
            silver_table=str(entry["silver_table"]),
            primary_keys=pks,
            watermark_column=str(entry["watermark_column"]),
            partition_by=tuple(str(col) for col in entry.get("partition_by", [])),
            path=entry.get("path"),
            options={str(k): str(v) for k, v in (entry.get("options") or {}).items()},
            jdbc=dict(entry.get("jdbc") or {}),
            dq_rules=dict(entry.get("dq_rules") or {}),
        )
        if not only_enabled or cfg.enabled:
            parsed.append(cfg)

    return parsed

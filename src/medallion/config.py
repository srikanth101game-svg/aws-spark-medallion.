"""Load pipeline.yaml for one environment, with ${VAR:-default} expansion.

On EMR the config is shipped with `spark-submit --files s3://.../pipeline.yaml`, which puts
a copy in the driver's working directory, so we fall back to the file's basename.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from typing import Any

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


def _expand(value: Any) -> Any:
    if isinstance(value, str):
        return _ENV_PATTERN.sub(lambda m: os.environ.get(m.group(1), m.group(2) or ""), value)
    if isinstance(value, dict):
        return {k: _expand(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_expand(v) for v in value]
    return value


@dataclass
class PipelineConfig:
    env: str
    project: str
    common: dict
    spark: dict
    paths: dict
    fx: dict
    snowflake: dict
    raw: dict = field(repr=False, default_factory=dict)

    def path(self, layer: str, table: str) -> str:
        return f"{self.paths[layer].rstrip('/')}/{table}"


def load_config(config_path: str, env: str) -> PipelineConfig:
    candidates = [config_path, os.path.basename(config_path)]
    resolved = next((p for p in candidates if os.path.exists(p)), None)
    if resolved is None:
        raise FileNotFoundError(f"Config not found at any of {candidates}")

    with open(resolved, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    if env not in raw:
        raise KeyError(f"Environment '{env}' not in config. Have: {[k for k in raw if k not in ('project', 'common')]}")

    env_cfg = _expand(raw[env])
    return PipelineConfig(
        env=env,
        project=raw["project"],
        common=_expand(raw.get("common", {})),
        spark=env_cfg.get("spark", {}),
        paths=env_cfg["paths"],
        fx=env_cfg["fx"],
        snowflake=env_cfg["snowflake"],
        raw=raw,
    )

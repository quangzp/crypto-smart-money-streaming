"""Gold layer (T2.4): silver → gold transform + GE validation (AD8).

Thiết kế: ``docs/design/gold.md``. Batch runner: ``python -m smplatform.gold.batch``.
"""

from smplatform.gold.schema import (
    G_ALERTS_SCHEMA,
    G_NETFLOW_BY_TOKEN_SCHEMA,
    G_NETFLOW_SCHEMA,
    GoldConfig,
    Label,
    load_config,
    load_registry,
    normalize_entity_key,
)
from smplatform.gold.transform import (
    SuppressedStats,
    build_alerts,
    build_netflow,
    build_netflow_by_token,
    enrich,
)

__all__ = [
    "G_ALERTS_SCHEMA",
    "G_NETFLOW_BY_TOKEN_SCHEMA",
    "G_NETFLOW_SCHEMA",
    "GoldConfig",
    "Label",
    "SuppressedStats",
    "build_alerts",
    "build_netflow",
    "build_netflow_by_token",
    "enrich",
    "load_config",
    "load_registry",
    "normalize_entity_key",
]

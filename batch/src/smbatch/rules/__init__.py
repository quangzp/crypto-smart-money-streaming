"""Rule nghiệp vụ dùng chung cho luồng Batching (gold ``final``) và luồng Real-time (T3.1).

Thiết kế: ``docs/design/gold.md``. Ngưỡng: ``config/gold.yaml`` (AD8-2).
"""

from smbatch.rules.baseline import apply_z_score
from smbatch.rules.schema import (
    G_ALERTS_SCHEMA,
    G_BASELINE_SCHEMA,
    G_NETFLOW_BY_TOKEN_SCHEMA,
    G_NETFLOW_SCHEMA,
    GoldConfig,
    Label,
    load_config,
    load_registry,
    normalize_entity_key,
)
from smbatch.rules.transform import (
    SuppressedStats,
    build_alerts,
    build_netflow,
    build_netflow_by_token,
    enrich,
)

__all__ = [
    "G_ALERTS_SCHEMA",
    "G_BASELINE_SCHEMA",
    "G_NETFLOW_BY_TOKEN_SCHEMA",
    "G_NETFLOW_SCHEMA",
    "GoldConfig",
    "Label",
    "SuppressedStats",
    "apply_z_score",
    "build_alerts",
    "build_netflow",
    "build_netflow_by_token",
    "enrich",
    "load_config",
    "load_registry",
    "normalize_entity_key",
]

from __future__ import annotations

import os

LAKE = os.environ.get("LAKE_ROOT", "s3a://lakehouse/lake")


CHECKPOINTS = os.environ.get("CHECKPOINT_ROOT", "s3a://lakehouse/checkpoints")


KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka.smart-money.svc.cluster.local:9092")


KEYSPACE = os.environ.get("CASSANDRA_KEYSPACE", "smart_money")

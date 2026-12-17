"""Unified EDA facade re-exporting DB, Redis, Kafka Producer/Outbox, and Kafka Consumer modules."""
from __future__ import annotations

import logging
import os

from shared.db import get_primary_pool, get_replica_pool, query_replica, with_transaction
from shared.kafka_consumer import event_already_processed, start_consumer, utc_now
from shared.kafka_producer import enqueue_outbox, make_producer, start_outbox_relay
from shared.redis_locks import acquire_lease_with_fencing, get_redis, increment_sliding_window


def configure_logging(service_name: str) -> logging.Logger:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s | %(name)s | %(levelname)s | %(message)s",
    )
    return logging.getLogger(service_name)


__all__ = [
    "acquire_lease_with_fencing",
    "configure_logging",
    "enqueue_outbox",
    "event_already_processed",
    "get_primary_pool",
    "get_redis",
    "get_replica_pool",
    "increment_sliding_window",
    "make_producer",
    "query_replica",
    "start_consumer",
    "start_outbox_relay",
    "utc_now",
    "with_transaction",
]

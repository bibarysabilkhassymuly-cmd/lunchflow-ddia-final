"""Protocol Buffers binary serialization & JSON comparison helpers."""
from __future__ import annotations

import json
import time
from typing import Any

from google.protobuf.json_format import MessageToDict

from shared import lunchflow_pb2


def encode_order_created(data: dict[str, Any]) -> bytes:
    msg = lunchflow_pb2.OrderCreated(
        event_id=str(data["event_id"]),
        schema_version=int(data.get("schema_version", 1)),
        order_id=str(data["order_id"]),
        customer_name=str(data["customer_name"]),
        event_name=str(data["event_name"]),
        meal=str(data["meal"]),
        quantity=int(data["quantity"]),
        unit_price=float(data["unit_price"]),
        total=float(data["total"]),
        payment_method=str(data["payment_method"]),
        lamport_clock=int(data.get("lamport_clock", 0)),
        occurred_at=str(data["occurred_at"]),
        metadata_json=str(data.get("metadata_json", "{}")),
    )
    return msg.SerializeToString()


def decode_order_created(raw: bytes) -> dict[str, Any]:
    msg = lunchflow_pb2.OrderCreated()
    msg.ParseFromString(raw)
    return MessageToDict(msg, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)


def encode_payment_event(data: dict[str, Any]) -> bytes:
    msg = lunchflow_pb2.PaymentEvent(
        event_id=str(data["event_id"]),
        schema_version=int(data.get("schema_version", 1)),
        event_type=str(data["event_type"]),
        payment_id=str(data["payment_id"]),
        order_id=str(data["order_id"]),
        customer_name=str(data["customer_name"]),
        event_name=str(data["event_name"]),
        meal=str(data["meal"]),
        quantity=int(data["quantity"]),
        amount=float(data["amount"]),
        payment_method=str(data["payment_method"]),
        payment_status=str(data["payment_status"]),
        fencing_token=int(data.get("fencing_token", 0)),
        lamport_clock=int(data.get("lamport_clock", 0)),
        occurred_at=str(data["occurred_at"]),
    )
    return msg.SerializeToString()


def decode_payment_event(raw: bytes) -> dict[str, Any]:
    msg = lunchflow_pb2.PaymentEvent()
    msg.ParseFromString(raw)
    return MessageToDict(msg, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)


def encode_kitchen_event(data: dict[str, Any]) -> bytes:
    msg = lunchflow_pb2.KitchenEvent(
        event_id=str(data["event_id"]),
        schema_version=int(data.get("schema_version", 1)),
        event_type=str(data["event_type"]),
        ticket_id=str(data["ticket_id"]),
        order_id=str(data["order_id"]),
        event_name=str(data["event_name"]),
        meal=str(data["meal"]),
        quantity=int(data["quantity"]),
        kitchen_status=str(data["kitchen_status"]),
        reason=str(data.get("reason", "")),
        fencing_token=int(data.get("fencing_token", 0)),
        lamport_clock=int(data.get("lamport_clock", 0)),
        occurred_at=str(data["occurred_at"]),
    )
    return msg.SerializeToString()


def decode_kitchen_event(raw: bytes) -> dict[str, Any]:
    msg = lunchflow_pb2.KitchenEvent()
    msg.ParseFromString(raw)
    return MessageToDict(msg, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)


def encode_dlq(data: dict[str, Any]) -> bytes:
    msg = lunchflow_pb2.DeadLetterEnvelope(
        event_id=str(data["event_id"]),
        source_topic=str(data["source_topic"]),
        consumer_group=str(data["consumer_group"]),
        order_id=str(data.get("order_id", "")),
        event_type=str(data.get("event_type", "")),
        error_message=str(data["error_message"]),
        retry_count=int(data.get("retry_count", 0)),
        raw_payload=bytes(data.get("raw_payload", b"")),
        failed_at=str(data["failed_at"]),
    )
    return msg.SerializeToString()


def compare_json_vs_protobuf(sample: dict[str, Any], iterations: int = 500) -> dict[str, Any]:
    t0 = time.perf_counter()
    json_bytes = b""
    for _ in range(iterations):
        json_bytes = json.dumps(sample, ensure_ascii=False).encode("utf-8")
    json_ms = round((time.perf_counter() - t0) * 1000, 3)

    t1 = time.perf_counter()
    proto_bytes = b""
    for _ in range(iterations):
        proto_bytes = encode_order_created(sample)
    proto_ms = round((time.perf_counter() - t1) * 1000, 3)

    savings = round(((len(json_bytes) - len(proto_bytes)) / len(json_bytes)) * 100, 1)
    return {
        "message_type": "OrderCreated",
        "iterations": iterations,
        "json_bytes": len(json_bytes),
        "protobuf_bytes": len(proto_bytes),
        "savings_percent": savings,
        "json_encode_ms": json_ms,
        "protobuf_encode_ms": proto_ms,
        "protobuf_hex_preview": proto_bytes[:64].hex(),
        "json_sample": json_bytes.decode("utf-8"),
    }

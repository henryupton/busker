"""What the landing leg expects: tables per bus-lane event, and their column reshapes."""

from __future__ import annotations

import hashlib
import json

from busker.config import Broker, landing_source, table_name_for


def _bus_emits(broker: Broker):
    for item in broker.producers.values():
        if not item.enabled:
            continue
        producer = item.body
        for emit in producer.get("emits") or []:
            if isinstance(emit, dict) and emit.get("lane") == "bus":
                table = emit.get("table") or table_name_for(emit.get("event", ""))
                yield producer, emit, f"{landing_source(producer)}.{table}"


def landing_tables(broker: Broker) -> dict[str, dict]:
    """Mirror of the config module's landing_tables output."""
    warehouse = any(
        s.enabled
        and broker.destinations.get(s.body.get("destination")) is not None
        and broker.destinations[s.body["destination"]].body.get("type") == "warehouse"
        for s in broker.subscriptions.values()
    )
    if not warehouse:
        return {}
    tables: dict[str, dict] = {}
    for producer, emit, key in _bus_emits(broker):
        entry = tables.setdefault(key, {"sources": set(), "event_types": []})
        entry["sources"].add(producer["name"])
        entry["event_types"].append(emit["event"])
    return {
        k: {"sources": sorted(v["sources"]), "event_types": sorted(v["event_types"])} for k, v in sorted(tables.items())
    }


def landing_maps(broker: Broker) -> dict[str, dict]:
    """One column-reshape record per landing table whose emit declares `columns`."""
    records = {}
    for producer, emit, key in _bus_emits(broker):
        if not emit.get("columns"):
            continue
        record = {"stream": key, "source": producer["name"], "event_type": emit["event"], "columns": emit["columns"]}
        record["file_hash"] = hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()
        records[key] = record
    return records

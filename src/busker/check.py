"""Schema and cross-file checks for a broker directory."""

from __future__ import annotations

import json
from importlib import resources
from pathlib import Path

from jsonschema import validators

from busker.config import ENVELOPE_COLUMNS, KINDS, Broker, Item, table_name_for


def _validators() -> dict:
    out = {}
    for kind, key in KINDS.items():
        schema = json.loads(resources.files("busker.schemas").joinpath(f"{key}.schema.json").read_text())
        cls = validators.validator_for(schema)
        out[kind] = cls(schema)
    return out


def _schema(item: Item, validator) -> list[str]:
    return [
        f"{item.path}: {'/'.join(map(str, err.absolute_path)) or '<root>'}: {err.message}"
        for err in sorted(validator.iter_errors(item.doc), key=lambda e: list(map(str, e.absolute_path)))
    ]


def _producer(item: Item, registry: set[str] | None) -> list[str]:
    out: list[str] = []
    producer = item.body
    via = (producer.get("publish") or {}).get("via")
    shared: dict[str, list[str]] = {}
    emits = [e for e in producer.get("emits") or [] if isinstance(e, dict)]
    for emit in emits:
        if emit.get("lane") == "bus":
            table = emit.get("table") or table_name_for(emit.get("event", ""))
            shared.setdefault(table, []).append(emit.get("event", ""))
    for emit in emits:
        event = emit.get("event", "<unnamed>")
        ref = emit.get("registry_ref")
        if registry is not None:
            if via == "iam" and not ref:
                out.append(f"{item.path}: emit '{event}' has no registry_ref; iam producers publish registered events")
            if ref and ref not in registry:
                out.append(f"{item.path}: emit '{event}' registry_ref '{ref}' is not in the registry")
        for column in emit.get("columns") or {}:
            if column in ENVELOPE_COLUMNS:
                out.append(f"{item.path}: emit '{event}' maps envelope column '{column}', which lands automatically")
        table = emit.get("table") or table_name_for(event)
        if emit.get("columns") and len(shared.get(table, [])) > 1:
            out.append(f"{item.path}: emit '{event}' maps columns but shares table '{table}'")
    return out


def _subscription(item: Item, broker: Broker) -> list[str]:
    out: list[str] = []
    sub = item.body
    dest_name, source, events = sub.get("destination"), sub.get("source"), sub.get("events")
    dest = broker.destinations.get(dest_name)
    if dest is None:
        out.append(f"{item.path}: destination '{dest_name}' has no destinations/{dest_name}.yml")
    wildcard = source == "*" or events == "*"
    if wildcard and dest is not None and dest.body.get("type") != "warehouse":
        out.append(f'{item.path}: "*" is reserved for a warehouse destination')
    if source == "*":
        return out
    producer = broker.producers.get(source)
    if producer is None:
        out.append(f"{item.path}: source '{source}' has no producers/{source}.yml")
        return out
    if events == "*":
        return out
    emitted = {e.get("event") for e in producer.body.get("emits") or [] if isinstance(e, dict)}
    out.extend(
        f"{item.path}: event '{event}' is not in producer '{source}' emits"
        for event in events or []
        if event not in emitted
    )
    return out


def check(broker: Broker, registry_dir: Path | None = None) -> list[str]:
    registry = {p.stem for p in registry_dir.glob("*.y*ml")} if registry_dir else None
    schemas = _validators()
    out: list[str] = []
    for kind, key in KINDS.items():
        for stem, item in broker.kind(kind).items():
            if item.error:
                out.append(f"{item.path}: invalid YAML: {item.error}")
                continue
            errors = _schema(item, schemas[kind])
            out.extend(errors)
            if errors:
                continue
            if item.body.get("name") != stem:
                out.append(f"{item.path}: {key}.name '{item.body.get('name')}' does not match the filename")
            # A disabled item is declared intent; its refs are checked when it is enabled.
            if not item.enabled:
                continue
            if kind == "producers":
                out.extend(_producer(item, registry))
            elif kind == "subscriptions":
                out.extend(_subscription(item, broker))
    return out

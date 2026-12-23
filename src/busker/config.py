"""Load a broker directory: one item per YAML file under producers/, destinations/, subscriptions/."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml

KINDS = {"producers": "producer", "destinations": "destination", "subscriptions": "subscription"}
ENVELOPE_COLUMNS = frozenset({"id", "source", "event_type", "entity_id", "occurred_at", "payload"})


@dataclass
class Item:
    path: Path
    doc: dict | None
    error: str | None = None

    @property
    def body(self) -> dict:
        if not isinstance(self.doc, dict):
            return {}
        return self.doc.get(KINDS[self.path.parent.name]) or {}

    @property
    def enabled(self) -> bool:
        return bool(self.body.get("enabled", True))


@dataclass
class Broker:
    root: Path
    producers: dict[str, Item] = field(default_factory=dict)
    destinations: dict[str, Item] = field(default_factory=dict)
    subscriptions: dict[str, Item] = field(default_factory=dict)

    def kind(self, kind: str) -> dict[str, Item]:
        return getattr(self, kind)


def load(root: Path) -> Broker:
    broker = Broker(root=root)
    for kind in KINDS:
        base = root / kind
        if not base.is_dir():
            continue
        for path in sorted([*base.glob("*.yml"), *base.glob("*.yaml")]):
            try:
                doc = yaml.safe_load(path.read_text()) or {}
                broker.kind(kind)[path.stem] = Item(path, doc)
            except yaml.YAMLError as exc:
                broker.kind(kind)[path.stem] = Item(path, None, str(exc))
    return broker


def table_name_for(event: str) -> str:
    return event.replace(".", "_").replace("-", "_")


def landing_source(producer: dict) -> str:
    publish = producer.get("publish") or {}
    if publish.get("via") == "webhook_receiver" and publish.get("webhook_source"):
        return publish["webhook_source"]
    return producer.get("name", "")

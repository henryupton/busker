"""Render the topology explorer: producers left, destinations right, subscriptions as edges."""

from __future__ import annotations

import json
from importlib import resources

from busker.config import Broker, landing_source, table_name_for


def _landing(producer: dict, event: str) -> str:
    table = "events" if event == "*" else table_name_for(event)
    return f"{landing_source(producer)}.{table}"


def payload(broker: Broker, env: str) -> dict:
    producers = {n: i for n, i in broker.producers.items() if i.body}
    destinations = {n: i for n, i in broker.destinations.items() if i.body}
    nodes, edges = [], []

    for item in producers.values():
        p, publish = item.body, item.body.get("publish") or {}
        nodes.append(
            {
                "id": f"p:{p['name']}",
                "kind": "producer",
                "label": p["name"],
                "via": publish.get("via", ""),
                "auth_scheme": (publish.get("auth") or {}).get("scheme"),
                "webhook_source": publish.get("webhook_source"),
                "enabled": item.enabled,
                "description": p.get("description", ""),
                "emits": [
                    {
                        "event": e.get("event", ""),
                        "lane": e.get("lane", ""),
                        "registry_ref": e.get("registry_ref"),
                        "description": e.get("description", ""),
                        "landing": _landing(p, e.get("event", "")) if e.get("lane") in ("bus", "bulk") else None,
                    }
                    for e in p.get("emits") or []
                    if isinstance(e, dict)
                ],
            }
        )
    for item in destinations.values():
        d = item.body
        nodes.append(
            {
                "id": f"d:{d['name']}",
                "kind": "destination",
                "label": d["name"],
                "type": d.get("type", ""),
                "enabled": item.enabled,
                "description": d.get("description", ""),
                "endpoint": d.get("endpoint"),
                "queue_arn": d.get("queue_arn"),
                "function_arn": d.get("function_arn"),
                "stream": d.get("stream"),
                "rate_limit": d.get("rate_limit_per_second"),
            }
        )

    bus_producers = [
        i
        for i in producers.values()
        if any(isinstance(e, dict) and e.get("lane") == "bus" for e in i.body.get("emits") or [])
    ]
    for sub_item in broker.subscriptions.values():
        s = sub_item.body
        dest = destinations.get(s.get("destination", ""))
        if not s or dest is None:
            continue
        wildcard = s.get("source") == "*"
        sources = bus_producers if wildcard else [producers[s["source"]]] if s.get("source") in producers else []
        for p in sources:
            edges.append(
                {
                    "name": s["name"],
                    "tier": s.get("tier"),
                    "owner": s.get("owner", ""),
                    "events": s.get("events", []),
                    "payload": s.get("payload"),
                    "description": s.get("description", ""),
                    "source": f"p:{p.body['name']}",
                    "target": f"d:{dest.body['name']}",
                    "kind": "catchall" if wildcard else "subscription",
                    "live": sub_item.enabled and p.enabled and dest.enabled,
                }
            )

    # Webhook feeds and bulk catch-alls bypass the bus, drawn to the warehouse node.
    warehouse = next((n for n, d in destinations.items() if d.body.get("type") == "warehouse"), None)
    for item in producers.values() if warehouse else []:
        p, publish = item.body, item.body.get("publish") or {}
        feed = None
        if publish.get("webhook_source"):
            feed = f"full feed -> {publish['webhook_source']}.events"
        elif any(
            isinstance(e, dict) and e.get("event") == "*" and e.get("lane") == "bulk" for e in p.get("emits") or []
        ):
            feed = f"bulk catch-all -> {_landing(p, '*')}"
        if feed:
            edges.append(
                {
                    "name": feed,
                    "source": f"p:{p['name']}",
                    "target": f"d:{warehouse}",
                    "kind": "bulk",
                    "events": ["*"],
                    "live": item.enabled,
                }
            )
    return {"env": env, "nodes": nodes, "edges": edges}


def render(broker: Broker, env: str) -> str:
    here = resources.files("busker.topology")
    data = json.dumps(payload(broker, env), separators=(",", ":"))
    return (
        here.joinpath("template.html")
        .read_text()
        .replace("/*__D3__*/", here.joinpath("d3.v7.min.js").read_text())
        .replace("/*__DATA__*/", data)
    )

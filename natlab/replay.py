"""Replay a captured timeline from JSON.

A replay script is plain JSON enough to keep in a bug report: a header that
selects the pool, sync delay and policy, then an ordered list of steps.  The
point of the format is that the *wire values* of a reply can be frozen —
``gen``/``token`` included — so a packet captured before a port was recycled
can be re-injected verbatim later.

Example::

    {
      "pool": {"size": 2, "public_ip": "198.51.100.7", "first_port": 40000},
      "sync": {"latency": 6.0},
      "policy": {"kind": "quick", "wire_identifiers": true},
      "steps": [
        {"at": 0,  "op": "request", "flow": ["192.0.2.20", 5555, "203.0.113.90", 443], "id": "a"},
        {"at": 10, "op": "close",   "flow": ["192.0.2.20", 5555, "203.0.113.90", 443]},
        {"at": 12, "op": "request", "flow": ["192.0.2.21", 5556, "203.0.113.91", 443], "id": "b"},
        {"at": 30, "op": "reply",   "request": "a", "id": "a-late"},
        {"at": 90, "op": "reply",   "request": "a", "id": "a-very-late",
         "gen": 7, "token": null},
        {"at": 3,  "op": "switch_owner"}
      ]
    }

``gen``/``token`` omitted means "echo what the request carried".  An explicit
``null`` means "replay a packet whose wire value was absent".  A ``reply`` step
is scheduled from the step's ``at`` using either ``delay`` (relative, default
8) or ``arrival`` (absolute tick).  Steps other than ``reply`` are executed in
ascending ``at`` order; the clock only moves forward.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from natlab.harness import Delivery, Simulation
from natlab.packet import FlowId
from natlab.policies import PolicyBase, by_name
from natlab.topology import Link

_SCHEMA = "natlab.replay/1"


class ScriptError(ValueError):
    pass


@dataclass
class ReplayResult:
    policy: str
    deliveries: list[Delivery]
    accepted: int
    declined: int
    switches: list[float]
    stranded_ports: list[int]

    @property
    def cross_talk(self) -> int:
        return sum(1 for d in self.deliveries if d.status == "cross-talk")

    def rows(self) -> Iterable[dict[str, Any]]:
        for d in self.deliveries:
            yield {
                "reply": d.reply_id,
                "origin": f"{d.origin.private_ip}:{d.origin.private_port}",
                "delivered_to": None
                if d.delivered_to is None
                else f"{d.delivered_to.private_ip}:{d.delivered_to.private_port}",
                "status": d.status,
                "reason": d.reason,
                "at": round(d.at, 3),
            }


def load_script(path: str | Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    return validate_script(data)


def validate_script(data: Any) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ScriptError("replay script must be a JSON object")
    schema = data.get("schema", _SCHEMA)
    if schema != _SCHEMA:
        raise ScriptError(f"unsupported schema {schema!r} (expected {_SCHEMA})")
    if "steps" not in data or not isinstance(data["steps"], list):
        raise ScriptError("script needs a 'steps' list")
    previous = float("-inf")
    for index, step in enumerate(data["steps"]):
        if not isinstance(step, dict):
            raise ScriptError(f"step {index} is not an object")
        if "at" not in step or "op" not in step:
            raise ScriptError(f"step {index} needs 'at' and 'op'")
        at = float(step["at"])
        # A reply may schedule a future arrival for a request issued earlier;
        # every other step is a direct action and must not reorder the timeline.
        if step["op"] != "reply" and at < previous:
            raise ScriptError(f"step {index} moves time backwards ({at} < {previous})")
        previous = max(previous, at)
        if step["op"] not in {"open", "close", "request", "reply", "switch_owner", "advance"}:
            raise ScriptError(f"step {index} has unknown op {step['op']!r}")
    return data


def _flow(raw: Any) -> FlowId:
    if isinstance(raw, list) and len(raw) == 4:
        return FlowId(str(raw[0]), int(raw[1]), str(raw[2]), int(raw[3]))
    if isinstance(raw, dict):
        return FlowId(
            str(raw["private_ip"]),
            int(raw["private_port"]),
            str(raw["peer_ip"]),
            int(raw["peer_port"]),
        )
    if isinstance(raw, str):
        private, peer = raw.split("->")
        pip, pport = private.rsplit(":", 1)
        peer_ip, peer_port = peer.rsplit(":", 1)
        return FlowId(pip, int(pport), peer_ip, int(peer_port))
    raise ScriptError(f"cannot read flow {raw!r}")


def _policy(raw: Any) -> PolicyBase:
    if isinstance(raw, str):
        return by_name(raw)
    if isinstance(raw, dict):
        kind = str(raw.get("kind", "quick"))
        return by_name(kind, brownfield=not bool(raw.get("wire_identifiers", True)))
    raise ScriptError(f"cannot read policy {raw!r}")


def replay(script: dict[str, Any]) -> ReplayResult:
    script = validate_script(script)
    policy = _policy(script.get("policy", {"kind": "quick", "wire_identifiers": True}))
    pool_cfg = script.get("pool", {})
    sync_cfg = script.get("sync", {})
    sim = Simulation(
        policy,
        pool_size=int(pool_cfg.get("size", 2)),
        public_ip=str(pool_cfg.get("public_ip", "198.51.100.7")),
        first_port=int(pool_cfg.get("first_port", 40000)),
        sync=Link(
            latency=float(sync_cfg.get("latency", 6.0)),
            jitter=float(sync_cfg.get("jitter", 0.0)),
            seed=int(sync_cfg.get("seed", 0)),
        ),
        seed=int(script.get("seed", 0)),
    )

    for step in script["steps"]:
        sim.advance(float(step["at"]))
        op = step["op"]
        if op == "open":
            sim.open(_flow(step["flow"]))
        elif op == "close":
            sim.close(_flow(step["flow"]))
        elif op == "request":
            sim.request(_flow(step["flow"]), step.get("payload", "request"), label=step["id"])
        elif op == "reply":
            kwargs: dict[str, Any] = {}
            if "gen" in step:
                kwargs["gen"] = step["gen"]
            if "token" in step:
                kwargs["token"] = step["token"]
            if "arrival" in step:
                kwargs["at"] = float(step["arrival"])
            else:
                kwargs["delay"] = float(step.get("delay", 8.0))
            sim.reply(step["request"], step["id"], step.get("payload", "reply"), **kwargs)
        elif op == "switch_owner":
            sim.switch_owner()
        elif op == "advance":
            pass  # the advance above is the whole operation

    sim.finish()
    return ReplayResult(
        policy=policy.name,
        deliveries=list(sim.deliveries),
        accepted=sim.opens_accepted,
        declined=sim.opens_declined,
        switches=list(sim.switches),
        stranded_ports=sorted(sim.stranded_ports()),
    )


def replay_file(path: str | Path) -> ReplayResult:
    return replay(load_script(path))


def dump_default_script(path: str | Path) -> None:
    """Write the canonical stale-reply script used in examples/ and tests."""
    script = {
        "schema": _SCHEMA,
        "description": "Port recycled under a captive reply; replay the stale packet late.",
        "pool": {"size": 2, "public_ip": "198.51.100.7", "first_port": 40000},
        "sync": {"latency": 6.0},
        "policy": {"kind": "quick", "wire_identifiers": True},
        "steps": [
            {"at": 0, "op": "request", "id": "a", "flow": ["192.0.2.20", 5555, "203.0.113.90", 443]},
            {"at": 0, "op": "reply", "id": "a-late", "request": "a", "arrival": 30},
            {"at": 0, "op": "reply", "id": "a-very-late", "request": "a", "arrival": 90},
            {"at": 10, "op": "close", "flow": ["192.0.2.20", 5555, "203.0.113.90", 443]},
            {"at": 12, "op": "request", "id": "b", "flow": ["192.0.2.21", 5556, "203.0.113.91", 443]},
            {"at": 12, "op": "reply", "id": "b-reply", "request": "b", "delay": 12},
            {"at": 50, "op": "close", "flow": ["192.0.2.21", 5556, "203.0.113.91", 443]},
            {"at": 60, "op": "open", "flow": ["192.0.2.22", 5557, "203.0.113.92", 443]},
            {"at": 95, "op": "advance"},
        ],
    }
    Path(path).write_text(json.dumps(script, indent=2) + "\n", encoding="utf-8")

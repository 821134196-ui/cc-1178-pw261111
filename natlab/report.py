"""Deterministic text reports for the lab.

Everything here is plain string building — no colour, no wall-clock reads, no
randomness — so two runs on the same inputs produce byte-identical output and
reports can be diffed in review.
"""

from __future__ import annotations

from typing import Iterable

from natlab.load import LoadResult
from natlab.scenario import ReuseStory, SwitchStory


def _fmt(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.3f}".rstrip("0").rstrip(".")
    return str(value)


def _table(headers: list[str], rows: Iterable[Iterable[object]]) -> str:
    cells = [[_fmt(c) for c in row] for row in rows]
    widths = [len(h) for h in headers]
    for row in cells:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))
    lines = ["  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))]
    lines.append("  ".join("-" * w for w in widths))
    for row in cells:
        lines.append("  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)))
    return "\n".join(lines)


def reuse_report(stories: Iterable[ReuseStory]) -> str:
    stories = list(stories)
    rows = []
    for s in stories:
        late = s.late_reply
        after = s.after_reservation_reply
        rows.append(
            [
                s.policy,
                s.slot_a.public_port,
                _fmt(None if s.slot_b is None else s.slot_b.public_port),
                _fmt(None if s.slot_c is None else s.slot_c.public_port),
                "yes" if s.reused_by_b else "no",
                "yes" if s.reused_by_c else "no",
                _fmt(None if late is None else f"{late.status}/{late.reason}"),
                _fmt(None if after is None else f"{after.status}/{after.reason}"),
                s.cross_talk,
            ]
        )
    table = _table(
        [
            "policy",
            "port A",
            "port B",
            "port C",
            "B reused A",
            "C reused A",
            "late reply @30",
            "late reply @90",
            "cross-talk",
        ],
        rows,
    )
    return "Port reallocation vs. captive replies\n" + table


def switch_report(stories: Iterable[SwitchStory]) -> str:
    rows = []
    for s in stories:
        rows.append(
            [
                s.policy,
                s.epoch,
                s.adopted,
                s.dropped_local,
                ",".join(str(p) for p in s.stranded_ports) or "-",
                s.orphaned_allocations,
                s.diverged_keys,
                _fmt(
                    None
                    if s.old_reply is None
                    else f"{s.old_reply.status}/{s.old_reply.reason}"
                ),
                _fmt(
                    None
                    if s.current_reply is None
                    else f"{s.current_reply.status}/{s.current_reply.reason}"
                ),
                s.cross_talk,
            ]
        )
    table = _table(
        [
            "policy",
            "epoch",
            "adopted",
            "lost-local",
            "stranded",
            "orphan",
            "diverged",
            "old reply",
            "new reply",
            "cross-talk",
        ],
        rows,
    )
    return "Owner switch during mapping sync\n" + table


def divergence_report(rows: Iterable[dict[str, object]]) -> str:
    rows = list(rows)
    table_rows = [
        [
            r["policy"],
            r["origin"],
            _fmt(r["status"]),
            _fmt(r["reason"]),
            _fmt(r["delivered_to"]),
            r["cross_talk"],
        ]
        for r in rows
    ]
    table = _table(
        ["policy", "origin", "status", "reason", "delivered_to", "cross-talk"],
        table_rows,
    )
    return "Divergent control plane: wrong claimed owner\n" + table


def load_report(results: Iterable[LoadResult]) -> str:
    rows = []
    for r in results:
        rows.append(
            [
                r.policy,
                r.offered,
                r.accepted,
                f"{r.accept_rate:.1%}",
                r.port_attempts,
                r.pool_events.get("exhausted_attempts", 0),
                f"{r.percentile(r.setup_wait, 0.50):.2f}",
                f"{r.percentile(r.setup_wait, 0.95):.2f}",
                f"{r.percentile(r.service_latency, 0.95):.2f}",
                r.cross_talk,
                r.stale_replies,
            ]
        )
    table = _table(
        [
            "policy",
            "offered",
            "accepted",
            "rate",
            "attempts",
            "exhausted",
            "setup p50",
            "setup p95",
            "service p95",
            "cross-talk",
            "stale",
        ],
        rows,
    )
    return "Small pool: acceptance and latency\n" + table

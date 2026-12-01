"""Print the verdict for every return-path packet in a replay script.

Usage::

    python3 -m natlab.replay examples/stale_reply.replay.json
    python3 -m natlab.replay examples/stale_reply.replay.json --json
"""

from __future__ import annotations

import argparse
import json
import sys

from natlab.replay import ScriptError, replay_file


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="natlab.replay", description=__doc__)
    parser.add_argument("script", help="path to a natlab.replay/1 JSON script")
    parser.add_argument("--json", action="store_true", help="emit JSON rows")
    args = parser.parse_args(argv)

    try:
        result = replay_file(args.script)
    except (OSError, ScriptError, KeyError, ValueError) as exc:
        print(f"replay failed: {exc}", file=sys.stderr)
        return 2

    rows = list(result.rows())
    if args.json:
        print(
            json.dumps(
                {
                    "policy": result.policy,
                    "accepted": result.accepted,
                    "declined": result.declined,
                    "switches": result.switches,
                    "stranded_ports": result.stranded_ports,
                    "cross_talk": result.cross_talk,
                    "deliveries": rows,
                },
                indent=2,
                sort_keys=True,
            )
        )
    else:
        headers = ["reply", "origin", "delivered_to", "status", "reason", "at"]
        widths = [len(h) for h in headers]
        cells = [
            [
                str(r["reply"]),
                str(r["origin"]),
                "-" if r["delivered_to"] is None else str(r["delivered_to"]),
                str(r["status"]),
                str(r["reason"]),
                f"{r['at']:g}",
            ]
            for r in rows
        ]
        for row in cells:
            for i, cell in enumerate(row):
                widths[i] = max(widths[i], len(cell))
        print(f"policy: {result.policy}   cross-talk: {result.cross_talk}")
        print("  ".join(h.ljust(widths[i]) for i, h in enumerate(headers)))
        print("  ".join("-" * w for w in widths))
        for row in cells:
            print("  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row)))
    return 0


if __name__ == "__main__":
    sys.exit(main())

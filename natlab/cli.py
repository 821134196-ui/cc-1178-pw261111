"""Run the whole comparison and print three deterministic reports.

::

    python -m natlab.cli            # all reports
    python -m natlab.cli reuse      # one section
    python -m natlab.cli load --json

Exit status is 1 if any cross-talk was observed for a *safe* policy, which is
the property the lab is meant to guarantee.
"""

from __future__ import annotations

import argparse
import json
import sys

from natlab.load import run_workload
from natlab.policies import brownfield, greenfield
from natlab.report import divergence_report, load_report, reuse_report, switch_report
from natlab.scenario import (
    divergent_claim,
    owner_switch_during_sync,
    policy_matrix,
    stale_reply_after_reuse,
)

SECTIONS = ("reuse", "switch", "diverge", "load")


def collect_reuse():
    return [
        stale_reply_after_reuse(pol)
        for wire in (True, False)
        for pol in policy_matrix(wire_identifiers=wire)
    ]


def collect_switch():
    return [
        owner_switch_during_sync(pol)
        for wire in (True, False)
        for pol in policy_matrix(wire_identifiers=wire)
    ]


def collect_divergence():
    return [
        divergent_claim(pol)
        for wire in (True, False)
        for pol in policy_matrix(wire_identifiers=wire)
    ]


def collect_load(*, pool_size: int = 2, ticks: int = 200):
    results = []
    for factory in (greenfield, brownfield):
        for kind in ("hold", "quick", "trusting"):
            results.append(
                run_workload(
                    factory(kind),
                    pool_size=pool_size,
                    ticks=ticks,
                    stale_fraction=0.5,
                    stale_after=30.0,
                )
            )
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="natlab", description=__doc__)
    parser.add_argument(
        "sections",
        nargs="*",
        default=list(SECTIONS),
        help=f"sections to run: {', '.join(SECTIONS)} (default: all)",
    )
    parser.add_argument("--pool", type=int, default=2, help="load section pool size")
    parser.add_argument("--ticks", type=int, default=200, help="load section length")
    parser.add_argument("--json", action="store_true", help="emit JSON instead of tables")
    args = parser.parse_args(argv)

    unknown = [s for s in args.sections if s not in SECTIONS]
    if unknown:
        parser.error(f"unknown section(s): {', '.join(unknown)} (choose from {', '.join(SECTIONS)})")
    sections = [s for s in (args.sections or SECTIONS) if s in SECTIONS]
    reuse = collect_reuse() if "reuse" in sections else []
    switch = collect_switch() if "switch" in sections else []
    diverge = collect_divergence() if "diverge" in sections else []
    load = (
        collect_load(pool_size=args.pool, ticks=args.ticks) if "load" in sections else []
    )

    if args.json:
        payload = {
            "reuse": [s.as_dict() for s in reuse],
            "switch": [s.as_dict() for s in switch],
            "diverge": diverge,
            "load": [r.as_dict() for r in load],
        }
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        blocks = []
        if reuse:
            blocks.append(reuse_report(reuse))
        if switch:
            blocks.append(switch_report(switch))
        if diverge:
            blocks.append(divergence_report(diverge))
        if load:
            blocks.append(load_report(load))
        print("\n\n".join(blocks))

    leaked = sum(r.cross_talk for r in load if not r.policy.startswith("trusting"))
    # The divergent-topology section is expected to leak for brownfield: that
    # *is* the finding.  Report it, but do not fail the run for it.
    return 1 if leaked else 0


if __name__ == "__main__":
    sys.exit(main())

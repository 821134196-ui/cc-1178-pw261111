"""natlab — local address-rewrite and packet replay lab for pointwise NAT delivery.

The package models the forward and reverse halves of a NAT'd flow as *two
independent instances* that exchange mapping state through a replication log:

* :mod:`natlab.harness`   — forward NAT instance, reverse NAT instance, directed links
* :mod:`natlab.packet`    — flow ids, generation-carrying packets, port pools
* :mod:`natlab.replicator`— async, laggy mapping replication
* :mod:`natlab.policies`  — ``HoldThenRelease`` vs ``GenerationQuickReuse``
* :mod:`natlab.topology`  — toy routers + agreement/inconsistency scheduler
* :mod:`natlab.scenario`  — the "old reply arrives after port reallocation" timeline
* :mod:`natlab.load`      — accept rate / latency under a small, exhausted pool
* :mod:`natlab.report`    — deterministic text reports
"""

from natlab.harness import ForwardInstance, ReverseInstance, Simulation, build_pair
from natlab.packet import FlowId, Packet, PortPool, Slot
from natlab.policies import (
    HOLD,
    QUICK,
    HoldThenRelease,
    GenerationQuickReuse,
    brownfield,
    greenfield,
)
from natlab.topology import (
    AgreementScheduler,
    Inconsistency,
    Link,
    Routers,
    Topology,
)

__all__ = [
    "FlowId",
    "Packet",
    "PortPool",
    "Slot",
    "ForwardInstance",
    "ReverseInstance",
    "Simulation",
    "build_pair",
    "HoldThenRelease",
    "GenerationQuickReuse",
    "HOLD",
    "QUICK",
    "brownfield",
    "greenfield",
    "Topology",
    "Routers",
    "Link",
    "AgreementScheduler",
    "Inconsistency",
    "load",
    "replay",
    "report",
]

from natlab import load, replay, report  # noqa: E402,F401  (convenience re-exports)

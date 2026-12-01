"""Toy routers and an agreement/inconsistency scheduler.

Topologies are *control-plane*: they decide whether the two instances agree on
which flow owns a public endpoint at a given tick.  Two shapes are provided:

``Topology`` (``agree``)
    Synchronous agreement; :meth:`Topology.reverse_link` returns ``None``.

``DivergentTopology`` (``divergent``)
    A real replication hop (``reverse_link()``) plus declarative
    :class:`Inconsistency` windows in which the reverse instance resolves an
    endpoint to a *different* flow than the owner does.

An :class:`Inconsistency` is a declarative window: for ticks in
``[start, start + span)`` the reverse instance is made to believe the endpoint
is owned by ``claimed_owner`` rather than by whoever the replicated mapping
says.  It models a divergent control plane — a stale shard, a bad restore, a
half-applied migration — without disturbing the data plane's replication.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from natlab.packet import FlowId


@dataclass(frozen=True)
class Link:
    """A directed propagation delay between the instances (control plane)."""

    latency: float
    jitter: float = 0.0
    seed: int = 0

    def __post_init__(self) -> None:
        if self.latency < 0 or self.jitter < 0:
            raise ValueError("latency/jitter must be non-negative")


@dataclass(frozen=True)
class Inconsistency:
    """Make the reverse instance believe ``claimed_owner`` owns ``key``."""

    key: tuple[str, int]
    claimed_owner: FlowId
    start: float
    span: float

    def __post_init__(self) -> None:
        if self.span < 0:
            raise ValueError("span must be non-negative")

    def active(self, now: float) -> bool:
        return self.start <= now < self.start + self.span


class Topology:
    """Base: synchronous agreement, no injected windows."""

    name = "agree"

    def reverse_link(self) -> Optional[Link]:
        return None  # no replication hop at all; both sides get the decision

    def inconsistencies(self) -> list[Inconsistency]:
        return []

    def claimed_owner(self, key: tuple[str, int], now: float) -> Optional[FlowId]:
        for window in self.inconsistencies():
            if window.key == key and window.active(now):
                return window.claimed_owner
        return None


class DivergentTopology(Topology):
    """A replication hop plus windows where the reverse side resolves wrongly."""

    name = "divergent"

    def __init__(self, windows: list[Inconsistency], link: Optional[Link] = None):
        self._windows = list(windows)
        self._link = link

    def reverse_link(self) -> Optional[Link]:
        return self._link

    def inconsistencies(self) -> list[Inconsistency]:
        return list(self._windows)


class AgreementScheduler:
    """Decide, tick by tick, whether the two instances agree on an endpoint.

    Used by the harness before every reverse-side decision; the scheduler keeps
    the per-key history so reports can say *how long* the pair disagreed.
    """

    def __init__(self, topology: Optional[Topology] = None):
        self.topology = topology or Topology()
        self.disagreements = 0
        self.observed = 0
        self._windows: list[tuple[float, float, tuple[str, int], FlowId]] = []
        self._active: dict[tuple[str, int], tuple[FlowId, float]] = {}

    def claim(self, key: tuple[str, int], now: float) -> Optional[FlowId]:
        """The owner the reverse instance is told about, if it disagrees."""
        claim = self.topology.claimed_owner(key, now)
        self.observed += 1
        if claim is not None:
            self.disagreements += 1
            started = self._active.get(key)
            if started is None or started[0] != claim:
                self._active[key] = (claim, now)
        else:
            started = self._active.pop(key, None)
            if started is not None:
                self._windows.append((started[1], now, key, started[0]))
        return claim

    def finish(self, now: float) -> None:
        for (key, (owner, started)) in list(self._active.items()):
            self._windows.append((started, now, key, owner))
        self._active.clear()

    def windows(self) -> list[tuple[float, float, tuple[str, int], FlowId]]:
        return list(self._windows)

    def disagreement_ratio(self) -> float:
        return 0.0 if not self.observed else self.disagreements / self.observed


class Routers:
    """Named endpoints for the private side and the peer side.

    Addresses come from documentation ranges only; :meth:`__post_init__`
    enforces that so a scenario cannot accidentally target a real host.
    """

    private_net = "192.0.2.0/24"
    public_net = "198.51.100.0/24"

    def __init__(self, *, private_prefix: str = "192.0.2", public_ip: str = "198.51.100.7"):
        if private_prefix.rstrip(".") != "192.0.2":
            raise ValueError("private endpoints must live in TEST-NET-1 (192.0.2.0/24)")
        if not public_ip.startswith("198.51.100."):
            raise ValueError("public endpoints must live in TEST-NET-2 (198.51.100.0/24)")
        self.private_prefix = private_prefix
        self.public_ip = public_ip

    def private_ip(self, index: int) -> str:
        if not 0 <= index <= 254:
            raise ValueError("private host index out of range")
        return f"{self.private_prefix}.{index}"

    def flow(self, *, private_host: int, private_port: int, peer_host: int, peer_port: int) -> FlowId:
        return FlowId(
            private_ip=self.private_ip(private_host),
            private_port=private_port,
            peer_ip=f"203.0.113.{peer_host}",
            peer_port=peer_port,
        )

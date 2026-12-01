"""Acceptance rate and latency when a small pool runs out.

The workload is deliberately simple and deterministic:

* flows arrive every ``interval`` ticks (with jitter from a seeded SplitMix64);
* a flow that cannot get a public port retries once per tick for ``max_wait``
  ticks and is then rejected;
* an accepted flow lives ``lifetime`` ticks, sends one request immediately,
  schedules one reply ``reply_delay`` ticks later, and then closes;
* with probability ``stale_fraction`` per accepted flow, the peer's request is
  also captured and replayed *long after* the flow closed (``stale_after``
  ticks), modelling a packet that sat in the network while its port was
  recycled.

Three families of numbers come out:

* ``accept_rate`` — fraction of offered flows that eventually obtain a port.
  Hold parks ports for the whole hold window, so a small pool fills with
  reservations and later arrivals wait or are rejected.
* ``setup_wait`` — ticks from arrival to port assignment; ``service_latency``
  adds the round trip, i.e. what the user actually feels when the pool is tight.
* ``cross_talk`` — replayed replies that were delivered to a flow other than
  the one that sent them.  Any non-zero value is a leaked mapping.
"""

from __future__ import annotations

from dataclasses import dataclass
from natlab.harness import Simulation
from natlab.packet import FlowId
from natlab.policies import PolicyBase
from natlab.topology import Link


@dataclass
class LoadResult:
    policy: str
    offered: int
    accepted: int
    rejected: int
    accept_rate: float
    port_attempts: int
    setup_wait: list[float]
    service_latency: list[float]
    reply_latency: list[float]
    cross_talk: int
    dropped_replies: int
    stale_replies: int
    pool_events: dict[str, int]
    stranded_ports: list[int]
    peaks: dict[str, int]

    def percentile(self, values: list[float], q: float) -> float:
        if not values:
            return float("nan")
        ordered = sorted(values)
        if len(ordered) == 1:
            return ordered[0]
        pos = q * (len(ordered) - 1)
        lo = int(pos)
        hi = min(lo + 1, len(ordered) - 1)
        frac = pos - lo
        return ordered[lo] * (1 - frac) + ordered[hi] * frac

    def as_dict(self) -> dict[str, object]:
        return {
            "policy": self.policy,
            "offered": self.offered,
            "accepted": self.accepted,
            "rejected": self.rejected,
            "accept_rate": round(self.accept_rate, 4),
            "port_attempts": self.port_attempts,
            "setup_wait": _describe(self.setup_wait, self.percentile),
            "service_latency": _describe(self.service_latency, self.percentile),
            "reply_latency": _describe(self.reply_latency, self.percentile),
            "cross_talk": self.cross_talk,
            "stale_replies": self.stale_replies,
            "dropped_replies": self.dropped_replies,
            "pool_events": dict(self.pool_events),
            "stranded_ports": list(self.stranded_ports),
            "peaks": dict(self.peaks),
        }


def _describe(values: list[float], pct) -> dict[str, float]:
    if not values:
        return {"mean": float("nan"), "p50": float("nan"), "p95": float("nan"), "max": float("nan")}
    return {
        "mean": round(sum(values) / len(values), 3),
        "p50": round(pct(values, 0.50), 3),
        "p95": round(pct(values, 0.95), 3),
        "max": round(max(values), 3),
    }


class _Rng:
    def __init__(self, seed: int):
        self._state = (seed * 0x9E3779B97F4A7C15 + 0x1234567) & 0xFFFFFFFFFFFFFFFF

    def next(self) -> int:
        self._state = (self._state + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        return z ^ (z >> 31)

    def uniform(self) -> float:
        return self.next() / float(1 << 64)


def run_workload(
    policy: PolicyBase,
    *,
    pool_size: int = 2,
    ticks: int = 240,
    interval: float = 5.0,
    interval_jitter: float = 2.0,
    lifetime: float = 12.0,
    reply_delay: float = 9.0,
    max_wait: float = 40.0,
    stale_fraction: float = 0.0,
    stale_after: float = 60.0,
    sync_latency: float = 6.0,
    seed: int = 5,
) -> LoadResult:
    sim = Simulation(policy, pool_size=pool_size, sync=Link(latency=sync_latency), seed=seed)
    rng = _Rng(seed)
    next_arrival = 1.0
    seq = 0
    waiting: list[dict[str, object]] = []
    open_flows: list[dict[str, object]] = []
    arrivals: dict[str, float] = {}
    offered = 0
    rejected = 0
    setup_waits: list[float] = []
    stale_scheduled = 0
    peaks = {"allocated": 0, "parked": 0}

    tick = 0
    while tick <= ticks:
        sim.advance(float(tick))

        while next_arrival <= tick + 1e-9:
            seq += 1
            label = f"f{seq}"
            flow = FlowId(
                f"192.0.2.{10 + (seq % 200)}",
                40000 + (seq % 20000),
                f"203.0.113.{20 + (seq % 200)}",
                443,
            )
            offered += 1
            arrivals[label] = float(next_arrival)
            waiting.append(
                {
                    "flow": flow,
                    "arrival": float(next_arrival),
                    "deadline": float(next_arrival) + max_wait,
                    "label": label,
                }
            )
            next_arrival += interval + rng.uniform() * interval_jitter

        still_waiting = []
        for item in waiting:
            flow = item["flow"]
            label = str(item["label"])
            slot = sim.open(flow)  # type: ignore[arg-type]
            if slot is not None:
                setup_waits.append(sim.now - float(item["arrival"]))
                sim.request(flow, f"request-{label}", label=label)  # type: ignore[arg-type]
                sim.reply(label, f"reply-{label}", delay=reply_delay)
                item["close_at"] = sim.now + lifetime
                if stale_fraction > 0 and rng.uniform() < stale_fraction:
                    sim.reply(
                        label,
                        f"stale-{label}",
                        at=sim.now + lifetime + stale_after,
                    )
                    stale_scheduled += 1
                open_flows.append(item)
            elif sim.now >= float(item["deadline"]):
                rejected += 1
            else:
                still_waiting.append(item)
        waiting = still_waiting

        still_open = []
        for item in open_flows:
            if sim.now >= float(item["close_at"]):
                sim.close(item["flow"])  # type: ignore[arg-type]
            else:
                still_open.append(item)
        open_flows = still_open

        usage = sim.pool.usage()
        peaks["allocated"] = max(peaks["allocated"], usage["allocated"])
        peaks["parked"] = max(peaks["parked"], usage["parked"])
        tick += 1

    sim.finish()

    reply_latency: list[float] = []
    service_latency: list[float] = []
    cross = 0
    for d in sim.deliveries:
        if d.reply_id.startswith("reply-") and d.status == "delivered":
            reply_latency.append(d.latency)
            label = d.reply_id[len("reply-"):]
            service_latency.append(d.at - arrivals[label])
        if d.status == "cross-talk":
            cross += 1

    accepted_n = len(setup_waits)
    return LoadResult(
        policy=policy.name,
        offered=offered,
        accepted=accepted_n,
        rejected=rejected,
        accept_rate=(accepted_n / offered) if offered else float("nan"),
        port_attempts=sim.opens_attempted,
        setup_wait=setup_waits,
        service_latency=service_latency,
        reply_latency=reply_latency,
        cross_talk=cross,
        dropped_replies=sum(1 for d in sim.deliveries if d.status == "dropped"),
        stale_replies=stale_scheduled,
        pool_events={
            "exhausted_attempts": sim.opens_declined,
            "released_immediately": sim.a.stats.get("released-immediately", 0)
            + sim.b.stats.get("released-immediately", 0),
            "parked": sim.a.stats.get("parked", 0) + sim.b.stats.get("parked", 0),
            "hold_expired": sim.a.stats.get("hold-expired", 0)
            + sim.b.stats.get("hold-expired", 0),
        },
        stranded_ports=sorted(sim.stranded_ports()),
        peaks=peaks,
    )


def compare(policies: list[PolicyBase], **kwargs: object) -> list[LoadResult]:
    return [run_workload(policy, **kwargs) for policy in policies]  # type: ignore[arg-type]

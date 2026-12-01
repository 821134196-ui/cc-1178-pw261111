"""The timelines this lab exists to exercise.

Every scenario uses a mock/loopback-only surface: packets are plain objects
handed between in-process instances, addresses come from documentation
ranges, and nothing is transmitted.  Timelines are expressed in abstract ticks.

Three stories, all of the shape "a port changes hands while a packet for its
previous tenant is still in the network":

``stale_reply_after_reuse``
    A port is released, reissued to B, then A's captive replies land.
``stale_reply_during_hold``
    A port is reserved by hold-then-release and A's replies land inside and
    after the reservation.
``owner_switch_during_sync``
    Mapping ownership moves to the other instance while the mapping's
    replication is still in flight.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from natlab.harness import Delivery, Simulation
from natlab.packet import FlowId, Slot
from natlab.policies import PolicyBase, TrustingReuse, brownfield, greenfield
from natlab.topology import DivergentTopology, Inconsistency, Link

REPLAY_POOL = 2


@dataclass
class ReuseStory:
    """Result of the "old reply after port reallocation" timeline."""

    policy: str
    slot_a: Slot
    slot_b: Optional[Slot]
    slot_c: Optional[Slot]
    reused_by_b: bool
    reused_by_c: bool
    late_reply: Optional[Delivery]
    after_reservation_reply: Optional[Delivery]
    current_reply: Optional[Delivery]
    cross_talk: int
    stranded_ports: list[int]

    def as_dict(self) -> dict[str, object]:
        return {
            "policy": self.policy,
            "port_a": self.slot_a.public_port,
            "port_b": None if self.slot_b is None else self.slot_b.public_port,
            "port_c": None if self.slot_c is None else self.slot_c.public_port,
            "gen_a": self.slot_a.gen,
            "gen_b": None if self.slot_b is None else self.slot_b.gen,
            "gen_c": None if self.slot_c is None else self.slot_c.gen,
            "reused_by_b": self.reused_by_b,
            "reused_by_c": self.reused_by_c,
            "late_reply": _delivery_dict(self.late_reply),
            "after_reservation_reply": _delivery_dict(self.after_reservation_reply),
            "current_reply": _delivery_dict(self.current_reply),
            "cross_talk": self.cross_talk,
            "stranded_ports": list(self.stranded_ports),
        }


def _delivery_dict(d: Optional[Delivery]) -> Optional[dict[str, object]]:
    if d is None:
        return None
    return {
        "reply": d.reply_id,
        "origin": f"{d.origin.private_ip}:{d.origin.private_port}",
        "delivered_to": None
        if d.delivered_to is None
        else f"{d.delivered_to.private_ip}:{d.delivered_to.private_port}",
        "status": d.status,
        "reason": d.reason,
        "origin_open": d.origin_open,
        "at": round(d.at, 3),
        "latency": round(d.latency, 3),
    }


def stale_reply_after_reuse(policy: PolicyBase) -> ReuseStory:
    """A closes, its port is recycled twice, and A's captive replies land late.

    Timeline (ticks)::

        0   A opens (port P, generation g, token t_A) and sends a request
        10  A closes; quick frees P at once, hold reserves it until 55
        12  B opens.  Quick reuses P (g+1, t_B); hold parks P and gives B P+1
        14  B's own reply comes home
        30  A's late reply lands (inside hold's reservation)
        50  B closes
        60  C opens: quick takes P again (g+2, t_C), hold takes P after its
            reservation expired at 55
        90  A's very late reply lands, now racing C

    The late replies replay the exact generation/token the peer captured from
    A's request, and the harness routes by public port only, so this really
    exercises whether the mapping can tell the incarnations apart.
    """
    sim = Simulation(policy, pool_size=REPLAY_POOL, sync=Link(latency=6.0), seed=11)
    a = FlowId("192.0.2.20", 5555, "203.0.113.90", 443)
    b = FlowId("192.0.2.21", 5556, "203.0.113.91", 443)
    c = FlowId("192.0.2.22", 5557, "203.0.113.92", 443)

    sim.request(a, "a-request", label="a")
    slot_a = sim.owner.live[a]
    sim.reply("a", "a-late-reply", at=30)
    sim.reply("a", "a-very-late-reply", at=90)

    sim.advance(10)
    sim.close(a)
    sim.advance(12)
    sim.request(b, "b-request", label="b")
    slot_b = sim.owner.live.get(b)
    if slot_b is not None:
        sim.reply("b", "b-reply", delay=12)

    sim.advance(50)
    sim.close(b)
    sim.advance(60)
    slot_c = sim.open(c)

    sim.advance(95)
    sim.finish()

    return ReuseStory(
        policy=policy.name,
        slot_a=slot_a,
        slot_b=slot_b,
        slot_c=slot_c,
        reused_by_b=slot_b is not None and slot_b.key == slot_a.key,
        reused_by_c=slot_c is not None and slot_c.key == slot_a.key,
        late_reply=sim.by_reply.get("a-late-reply"),
        after_reservation_reply=sim.by_reply.get("a-very-late-reply"),
        current_reply=sim.by_reply.get("b-reply"),
        cross_talk=sum(1 for d in sim.deliveries if d.status == "cross-talk"),
        stranded_ports=sorted(sim.stranded_ports()),
    )


@dataclass
class SwitchStory:
    """Result of an owner switch that races the replication of a mapping."""

    policy: str
    switch_at: float
    adopted: int
    dropped_local: int
    stranded_ports: list[int]
    opened_on_new_owner: bool
    old_reply: Optional[Delivery]
    current_reply: Optional[Delivery]
    cross_talk: int
    epoch: int
    orphaned_allocations: int
    diverged_keys: int

    def as_dict(self) -> dict[str, object]:
        return {
            "policy": self.policy,
            "switch_at": self.switch_at,
            "adopted": self.adopted,
            "dropped_local": self.dropped_local,
            "stranded_ports": list(self.stranded_ports),
            "opened_on_new_owner": self.opened_on_new_owner,
            "old_reply": _delivery_dict(self.old_reply),
            "current_reply": _delivery_dict(self.current_reply),
            "cross_talk": self.cross_talk,
            "epoch": self.epoch,
            "orphaned_allocations": self.orphaned_allocations,
            "diverged_keys": self.diverged_keys,
        }


def owner_switch_during_sync(
    policy: PolicyBase,
    *,
    switch_at: float = 3.0,
    late_at: float = 40.0,
) -> SwitchStory:
    """Switch mapping ownership while the first mapping is still in flight.

    Timeline (ticks)::

        0   A opens on the forward instance; its ``add`` is still in flight
            (link latency 6)
        2   A closes (hold parks P until 47, quick frees P at once)
        3   ownership moves to the reverse instance.  Its view is empty, so it
            adopts nothing and the late ``add`` is refused by the epoch fence
        5   a new flow B is opened by the new owner
        40  A's reply lands on the demoted instance, whose view was fenced

    What the switch leaves behind is the policy difference: hold strands P —
    parked on the old owner's table, with the reservation expiry queued on an
    instance that is no longer authoritative — while quick has already put P
    back in the pool, where the new owner can legitimately hand it out.
    """
    sim = Simulation(policy, pool_size=REPLAY_POOL, sync=Link(latency=6.0), seed=17)
    a = FlowId("192.0.2.20", 5555, "203.0.113.90", 443)
    b = FlowId("192.0.2.21", 5556, "203.0.113.91", 443)

    sim.request(a, "a-request", label="a")
    sim.reply("a", "a-late", delay=late_at)

    sim.advance(2)
    sim.close(a)
    sim.advance(switch_at)
    sim.switch_owner()

    sim.advance(5)
    opened = sim.request(b, "b-request", label="b") is not None
    if opened:
        sim.reply("b", "b-reply", delay=12)

    sim.advance(late_at + 5)
    sim.finish()

    loss = sim.failover_losses[-1] if sim.failover_losses else {"adopted": 0, "dropped_local": 0}
    diverg = sim.divergences[-1] if sim.divergences else {
        "diverged_keys": 0,
        "orphaned_allocations": 0,
    }
    return SwitchStory(
        policy=policy.name,
        switch_at=switch_at,
        adopted=loss["adopted"],
        dropped_local=loss["dropped_local"],
        stranded_ports=sorted(sim.stranded_ports()),
        opened_on_new_owner=opened,
        old_reply=sim.by_reply.get("a-late"),
        current_reply=sim.by_reply.get("b-reply"),
        cross_talk=sum(1 for d in sim.deliveries if d.status == "cross-talk"),
        epoch=sim.owner.epoch,
        orphaned_allocations=diverg["orphaned_allocations"],
        diverged_keys=diverg["diverged_keys"],
    )


def policy_matrix(*, wire_identifiers: bool) -> list[PolicyBase]:
    """The policies at one control-plane flavour, unsafe control included."""
    if wire_identifiers:
        return [greenfield("hold"), greenfield("quick"), greenfield("trusting")]
    return [brownfield("hold"), brownfield("quick"), brownfield("trusting")]


def divergent_claim(policy: PolicyBase) -> dict[str, object]:
    """A divergent control plane tells the reverse instance the wrong flow.

    Two flows hold ports.  While both are live, the reverse instance is told
    that flow B owns *A's* endpoint and A owns B's.  A correct policy must not
    let A's reply be delivered to B: the claimed owner has a different slot, so
    the identifiers cannot match and the packet is refused.  A policy that
    cannot see identifiers can only deliver it to the wrong flow.

    Returns a row with the verdict for the mis-claimed flow and its current
    owner, plus whether the packet crossed.
    """
    sim = Simulation(policy, pool_size=REPLAY_POOL, sync=Link(latency=6.0), seed=23)
    a = FlowId("192.0.2.20", 5555, "203.0.113.90", 443)
    b = FlowId("192.0.2.21", 5556, "203.0.113.91", 443)

    sim.request(a, "a-request", label="a")
    sim.request(b, "b-request", label="b")
    slot_a = sim.owner.live[a]
    key_a = slot_a.key
    sim.topology = DivergentTopology(
        [Inconsistency(key_a, b, start=0.0, span=1000.0)], link=Link(latency=6.0)
    )
    sim.agreement.topology = sim.topology
    sim.reply("a", "a-reply", delay=10)
    sim.advance(20)
    sim.finish()

    d = sim.by_reply["a-reply"]
    return {
        "policy": policy.name,
        "status": d.status,
        "reason": d.reason,
        "delivered_to": None
        if d.delivered_to is None
        else f"{d.delivered_to.private_ip}:{d.delivered_to.private_port}",
        "origin": f"{d.origin.private_ip}:{d.origin.private_port}",
        "cross_talk": 1 if d.status == "cross-talk" else 0,
    }


def unsafe_control() -> TrustingReuse:
    return TrustingReuse(brownfield=True)

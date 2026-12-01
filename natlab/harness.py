"""Two NAT instances, the directed replication links between them, and a clock.

Forward-path requests land on one instance; return-path replies land on the
other.  The instance that allocates a public endpoint is the *mapping owner*
and publishes its decisions over a :class:`~natlab.replicator.Replicator`; the
other instance keeps a replicated :class:`~natlab.replicator.ReplicatedView`
and uses it to undo the translation.

Ownership can be handed over at runtime (:meth:`Simulation.switch_owner`).
The handover is deliberately pessimistic about the control plane: the new
owner adopts *only what it has replicated so far*, not the old owner's live
table.  That is the situation a real failover or shard move produces, and it
is where stale views and stranded reservations come from.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Optional

from natlab.packet import FlowId, Packet, PoolExhausted, PortPool, Slot
from natlab.policies import PolicyBase
from natlab.replicator import Entry, ReplicatedView, Replicator
from natlab.topology import AgreementScheduler, Link, Routers, Topology

PRIO_EXPIRE = 0
PRIO_REPLICATION = 1
PRIO_SWITCH = 2
PRIO_REPLY = 3


@dataclass
class Reservation:
    """A closed flow's public endpoint, kept out of circulation for a while."""

    flow: FlowId
    slot: Slot
    until: float


@dataclass
class Delivery:
    """The fate of one return-path packet at the instance that translated it.

    ``origin_open`` is whether the originating flow was still open at the
    tick the packet was *emitted* (not when it arrived).  A delivered packet
    with ``origin_open=False`` is a stale delivery: it reached its own flow
    after that flow had closed.  A packet delivered to a *different* flow is
    ``cross-talk`` and must never happen for a policy that validates
    identifiers.
    """

    reply_id: str
    origin: FlowId
    delivered_to: Optional[FlowId]
    status: str  # "delivered" | "cross-talk" | "dropped"
    reason: str  # "verified", "stale-token", "unknown", ...
    at: float
    sent_at: float
    origin_open: bool
    instance: str

    @property
    def latency(self) -> float:
        return self.at - self.sent_at

    @property
    def ok(self) -> bool:
        return self.status == "delivered"


class Instance:
    """One side of the pair.  Exactly one side is authoritative at a time."""

    role = "instance"

    def __init__(self, name: str, policy: PolicyBase, pool: Optional[PortPool] = None):
        self.name = name
        self.policy = policy
        self.pool = pool
        self.live: dict[FlowId, Slot] = {}
        self.by_key: dict[tuple[str, int], FlowId] = {}
        self.reservations: dict[tuple[str, int], Reservation] = {}
        self.view = ReplicatedView()
        self.outbox = Replicator()
        self.peer: Optional["Instance"] = None
        self.sim: Optional["Simulation"] = None
        self.epoch = 1
        self.authoritative = False
        self.stats: Counter[str] = Counter()

    # -- helpers -----------------------------------------------------------
    @property
    def other(self) -> "Instance":
        assert self.peer is not None
        return self.peer

    def _wire_slot(self, slot: Slot) -> Slot:
        """What this deployment puts in the replicated payload."""
        if self.policy.wire_identifiers():
            return slot
        return Slot(slot.public_ip, slot.public_port, 0, 0)

    def send(self, op: str, slot: Slot, flow: FlowId) -> Entry:
        assert self.sim is not None
        return self.outbox.send(
            op, self._wire_slot(slot), flow,
            epoch=self.epoch,
            wire_gen=self.policy.wire_identifiers(),
            now=self.sim.now,
        )

    # -- authoritative operations -----------------------------------------
    def open(self, flow: FlowId, now: float) -> Optional[Slot]:
        if not self.authoritative:
            raise RuntimeError(f"{self.name} is not the mapping owner")
        if self.pool is None:
            raise RuntimeError(f"{self.name} has no pool (it was demoted)")
        if flow in self.live:
            return self.live[flow]
        try:
            slot = self.pool.acquire(flow)
        except PoolExhausted:
            self.stats["declined"] += 1
            return None
        self.live[flow] = slot
        self.by_key[slot.key] = flow
        self.stats["accepted"] += 1
        self.send("add", slot, flow)
        return slot

    def close(self, flow: FlowId, now: float) -> bool:
        if not self.authoritative:
            raise RuntimeError(f"{self.name} is not the mapping owner")
        slot = self.live.pop(flow, None)
        if slot is None:
            self.stats["unknown-close"] += 1
            return False
        if self.by_key.get(slot.key) == flow:
            del self.by_key[slot.key]
        if self.policy.reuse_immediately() or self.policy.hold_ticks() <= 0:
            self.pool.release(slot.public_port)
            self.send("del", slot, flow)
            self.stats["released-immediately"] += 1
        else:
            hold = self.policy.hold_ticks()
            self.pool.park(slot.public_port, f"hold {flow.private_ip}:{flow.private_port}")
            self.reservations[slot.key] = Reservation(flow, slot, now + hold)
            self.stats["parked"] += 1
            assert self.sim is not None
            self.sim._schedule(
                now + hold, PRIO_EXPIRE, "expire", (self, slot.key)
            )
        return True

    def expire(self, key: tuple[str, int], now: float) -> bool:
        """End a hold.  A demoted instance leaves its holds stranded."""
        if not self.authoritative:
            self.stats["stranded-on-demotion"] += 1
            return False
        res = self.reservations.pop(key, None)
        if res is None:
            return False
        self.pool.unpark(res.slot.public_port)
        self.send("del", res.slot, res.flow)
        self.stats["hold-expired"] += 1
        return True

    # -- return-path translation ------------------------------------------
    def _validate(
        self, owner: FlowId, slot: Optional[Slot], pkt: Packet
    ) -> tuple[Optional[FlowId], str]:
        if slot is None:
            return None, "no-slot"
        if not self.policy.checks_identifiers():
            return owner, "unchecked"
        has_gen = pkt.gen is not None and bool(slot.gen)
        has_token = pkt.token is not None and bool(slot.token)
        if not has_gen and not has_token:
            if self.policy.accepts_unverifiable():
                return owner, "unverifiable-accepted"
            return None, "unverified"
        if has_token and pkt.token != slot.token:
            return None, "stale-token"
        if has_gen and pkt.gen != slot.gen:
            return None, "stale-gen"
        return owner, "verified"

    def _replicated_resolution(
        self, key: tuple[str, int], now: float
    ) -> tuple[Optional[FlowId], Optional[Slot], str]:
        mapping = self.view.mapping(key)
        if mapping is None:
            return None, None, "not-replicated"
        owner, slot = mapping.flow, mapping.slot
        if self.sim is None:
            return owner, slot, ""
        claimed = self.sim.agreement.claim(key, now)
        if claimed is None or claimed == owner:
            return owner, slot, ""
        # A divergent control plane says a different flow owns this endpoint.
        # Only a slot we actually believe belongs to *that* flow can be used to
        # validate the packet; without one we cannot safely deliver anything.
        claimed_slot = self.view.flow_slot(claimed)
        if claimed_slot is None:
            return None, None, "divergent-claim-without-slot"
        return claimed, claimed_slot, ""

    def resolve(
        self, pkt: Packet, now: float
    ) -> tuple[Optional[FlowId], str, Optional[Slot]]:
        """Map a public endpoint to (owner, verdict, slot) using this view.

        Replies normally land on the instance that does *not* own the mapping,
        so this is the replicated view in practice; the authoritative branch
        exists for direct calls (and for the owner resolving before its own
        replication has echoed back).

        On a divergent topology the reverse instance additionally consults its
        injected claim: it may resolve the endpoint to a *different* flow than
        the owner does.  The identifiers are then checked against whatever slot
        this instance believes belongs to the claimed flow, so a greenfield
        policy still rejects the packet on a token mismatch rather than
        delivering it to the wrong flow.
        """
        key = (pkt.public_ip, pkt.public_port)
        if self.authoritative:
            owner = self.by_key.get(key)
            if owner is None:
                return None, "unknown-endpoint", None
            slot = self.live.get(owner)
            failure = ""
        else:
            owner, slot, failure = self._replicated_resolution(key, now)
            if failure:
                return None, failure, None
        owner, reason = self._validate(owner, slot, pkt)
        return owner, reason, slot

    def handle_reply(self, pkt: Packet, now: float, reply_id: str) -> Delivery:
        owner, reason, _ = self.resolve(pkt, now)
        assert self.sim is not None
        # Was the origin flow still open when the peer emitted this packet?
        # Computing it at *send* time is what separates "a late packet for a
        # flow that has since closed" from "a live flow's packet".
        origin_open = self.sim.flow_open_at(pkt.flow, pkt.at)
        if owner is None:
            status = "dropped"
        elif owner == pkt.flow:
            status = "delivered"
        else:
            status = "cross-talk"
        delivery = Delivery(
            reply_id=reply_id,
            origin=pkt.flow,
            delivered_to=owner,
            status=status,
            reason=reason,
            at=now,
            sent_at=pkt.at,
            origin_open=origin_open,
            instance=self.name,
        )
        self.stats[f"reply-{status}"] += 1
        if status == "delivered" and not origin_open:
            self.stats["reply-delivered-stale"] += 1
        return delivery

    # -- ownership ---------------------------------------------------------
    def adopt_view(self) -> int:
        """Become the owner using only replicated state.

        Returns the number of mappings adopted.  Live state this instance had
        accumulated while it was not the owner is discarded: the replicated
        view is the only authority it trusts, which is the conservative
        choice a failover makes in practice.
        """
        self.live.clear()
        self.by_key.clear()
        self.reservations.clear()
        for key, mapping in self.view.current().items():
            self.live[mapping.flow] = mapping.slot
            self.by_key[key] = mapping.flow
        return len(self.live)

    def snapshot_to_peer(self) -> None:
        for flow, slot in self.live.items():
            self.send("add", slot, flow)

    def __repr__(self) -> str:
        return (
            f"<{type(self).__name__} {self.name} owner={self.authoritative} "
            f"live={len(self.live)} reserve={len(self.reservations)}>"
        )


class ForwardInstance(Instance):
    role = "forward"


class ReverseInstance(Instance):
    role = "reverse"


def build_pair(
    policy: PolicyBase,
    pool: PortPool,
    *,
    sync: Link = Link(latency=6.0, jitter=0.0),
    seed: int = 0,
) -> tuple[ForwardInstance, ReverseInstance]:
    """Construct the two instances and their directed replication links.

    The forward instance starts as the owner; the reverse instance starts with
    an empty view (it learns on the first ``add``).
    """
    forward = ForwardInstance("forward", policy, pool)
    reverse = ReverseInstance("reverse", policy)
    forward.peer = reverse
    reverse.peer = forward
    forward.outbox = Replicator(latency=sync.latency, jitter=sync.jitter, seed=seed)
    reverse.outbox = Replicator(latency=sync.latency, jitter=sync.jitter, seed=seed + 1)
    forward.authoritative = True
    forward.epoch = 1
    reverse.epoch = 1
    return forward, reverse


@dataclass(order=True)
class _Scheduled:
    at: float
    priority: int
    seq: int
    kind: str = field(compare=False)
    payload: object = field(compare=False)


class Simulation:
    """Discrete, deterministic clock shared by both instances."""

    def __init__(
        self,
        policy: PolicyBase,
        *,
        pool_size: int = 2,
        public_ip: str = "198.51.100.7",
        first_port: int = 40000,
        private_prefix: str = "192.0.2",
        sync: Link = Link(latency=6.0, jitter=0.0),
        seed: int = 0,
        topology: Optional[Topology] = None,
    ):
        self.policy = policy
        self.topology = topology or Topology()
        self.agreement = AgreementScheduler(self.topology)
        self.routers = Routers(private_prefix=private_prefix, public_ip=public_ip)
        self.pool = PortPool(public_ip, pool_size, first_port=first_port)
        self.a, self.b = build_pair(policy, self.pool, sync=sync, seed=seed)
        self.a.sim = self
        self.b.sim = self
        self.owner: Instance = self.a
        self.now = 0.0
        self._pending: list[_Scheduled] = []
        self._seq = 0
        self.recorded: dict[str, Packet] = {}
        self.emitted: list[Packet] = []
        self.deliveries: list[Delivery] = []
        self.by_reply: dict[str, Delivery] = {}
        self.switches: list[float] = []
        self.failover_losses: list[dict[str, int]] = []
        self.divergences: list[dict[str, int]] = []
        self.opens_attempted = 0
        self.opens_accepted = 0
        self.opens_declined = 0
        self.replies_sent = 0
        self.opened_at: dict[FlowId, float] = {}
        self.closed_at: dict[FlowId, float] = {}

    # -- public knob-free API ----------------------------------------------
    @property
    def other(self) -> Instance:
        return self.b if self.owner is self.a else self.a

    def flow_open(self, flow: FlowId) -> bool:
        return flow in self.owner.live

    def flow_open_at(self, flow: FlowId, at: float) -> bool:
        """Whether ``flow`` was open on the owner at tick ``at``.

        Derived from the close schedule rather than a second table: a flow is
        open from its first request until the tick it was closed.  Returns
        True for flows the simulation never opened (callers should not ask).
        """
        closed = self.closed_at.get(flow)
        if closed is None:
            return flow in self.owner.live or flow in self.a.live or flow in self.b.live
        opened = self.opened_at.get(flow, 0.0)
        return opened <= at < closed

    def _schedule(self, at: float, priority: int, kind: str, payload: object) -> None:
        self._seq += 1
        if at < self.now:
            at = self.now
        self._pending.append(_Scheduled(at, priority, self._seq, kind, payload))

    def open(self, flow: FlowId) -> Optional[Slot]:
        self.opens_attempted += 1
        slot = self.owner.open(flow, self.now)
        if slot is None:
            self.opens_declined += 1
        else:
            self.opens_accepted += 1
            self.opened_at.setdefault(flow, self.now)
            self.closed_at.pop(flow, None)
        return slot

    def close(self, flow: FlowId) -> bool:
        ok = self.owner.close(flow, self.now)
        if ok:
            self.closed_at[flow] = self.now
        return ok

    def request(self, flow: FlowId, payload: str, label: Optional[str] = None) -> Optional[Packet]:
        slot = self.owner.live.get(flow)
        if slot is None:
            slot = self.open(flow)
            if slot is None:
                return None
        wire = self.policy.wire_identifiers()
        pkt = Packet(
            flow=flow,
            payload=payload,
            private_ip=flow.private_ip,
            private_port=flow.private_port,
            public_ip=slot.public_ip,
            public_port=slot.public_port,
            gen=slot.gen if wire else None,
            token=slot.token if wire else None,
            at=self.now,
        )
        self.recorded[label or payload] = pkt
        self.emitted.append(pkt)
        return pkt

    def reply(
        self,
        request: str,
        reply_id: str,
        payload: str = "",
        *,
        delay: float = 8.0,
        at: Optional[float] = None,
        gen: object = ...,
        token: object = ...,
    ) -> Packet:
        """Schedule a return-path packet.

        By default the peer echoes the identifiers it saw on the request.
        Explicit ``gen``/``token`` (including ``None``) replay captured wire
        values verbatim, which is what the packet replayer does.
        """
        src = self.recorded[request]
        pkt = Packet(
            flow=src.flow,
            payload=payload,
            private_ip=src.private_ip,
            private_port=src.private_port,
            public_ip=src.public_ip,
            public_port=src.public_port,
            gen=src.gen if gen is ... else gen,  # type: ignore[arg-type]
            token=src.token if token is ... else token,  # type: ignore[arg-type]
            at=self.now,
        )
        arrival = at if at is not None else self.now + delay
        self.replies_sent += 1
        self._schedule(arrival, PRIO_REPLY, "reply", (reply_id, pkt))
        return pkt

    def switch_owner(self) -> None:
        """Hand mapping ownership to the other instance, using its stale view."""
        old, new = self.owner, self.other
        old.authoritative = False
        new.authoritative = True
        new.pool = self.pool
        old.pool = None
        old_live = len(old.live)
        new.epoch = max(old.epoch, new.epoch) + 1
        old.epoch = new.epoch
        adopted = new.adopt_view()
        new.view.fence(new.epoch)
        old.view.fence(new.epoch)
        old.live.clear()
        old.by_key.clear()
        old.reservations.clear()
        new.snapshot_to_peer()
        self.owner = new
        self.switches.append(self.now)
        self.failover_losses.append(
            {"adopted": adopted, "dropped_local": old_live}
        )

        diverged = 0
        for key, flow in new.by_key.items():
            alloc = self.pool.allocated.get(key[1])
            if alloc is None or (alloc.gen, alloc.token) != (
                new.live[flow].gen,
                new.live[flow].token,
            ):
                diverged += 1
        orphaned = [
            port
            for port in list(self.pool.allocated)
            if self.pool.allocated[port].key not in new.by_key
        ]
        self.divergences.append(
            {"diverged_keys": diverged, "orphaned_allocations": len(orphaned)}
        )

    # -- clock -------------------------------------------------------------
    def advance(self, to: float) -> None:
        if to < self.now:
            raise ValueError(f"time cannot move backwards ({to} < {self.now})")
        while True:
            next_t = self._next_time()
            if next_t is None or next_t > to:
                break
            self.now = max(self.now, next_t)
            self._fire_due()
        self.now = max(self.now, to)

    def finish(self) -> None:
        while True:
            next_t = self._next_time()
            if next_t is None:
                break
            self.now = max(self.now, next_t)
            self._fire_due()

    def _next_time(self) -> Optional[float]:
        candidates = [item.at for item in self._pending]
        for inst in (self.a, self.b):
            arrival = inst.outbox.next_arrival()
            if arrival is not None:
                candidates.append(arrival)
        return min(candidates) if candidates else None

    def _fire_due(self) -> None:
        now = self.now
        # 1. replication deliveries, in a stable order
        for inst in (self.a, self.b):
            for entry in inst.outbox.due(now):
                inst.peer.view.apply(entry)  # type: ignore[union-attr]
        # 2. local events at this tick, ordered by priority
        due = [item for item in self._pending if item.at <= now]
        self._pending = [item for item in self._pending if item.at > now]
        due.sort()
        for item in due:
            self._dispatch(item)

    def _dispatch(self, item: _Scheduled) -> None:
        if item.kind == "expire":
            inst, key = item.payload  # type: ignore[misc]
            inst.expire(key, self.now)
        elif item.kind == "reply":
            reply_id, pkt = item.payload  # type: ignore[misc]
            # Pointwise delivery: the return path lands on the instance that
            # does *not* own the mapping, so translation depends entirely on
            # what has been replicated to it by the time the packet arrives.
            delivery = self.other.handle_reply(pkt, self.now, reply_id)
            self.deliveries.append(delivery)
            if delivery.reply_id not in self.by_reply:
                self.by_reply[delivery.reply_id] = delivery
        else:  # pragma: no cover - guarded by construction
            raise RuntimeError(f"unknown scheduled event {item.kind!r}")

    # -- aggregate views ---------------------------------------------------
    def pending_events(self) -> int:
        return len(self._pending)

    def stranded_ports(self) -> list[int]:
        return list(self.pool.parked)

    def summary(self) -> dict[str, object]:
        return {
            "policy": self.policy.name,
            "now": self.now,
            "opens": {
                "attempted": self.opens_attempted,
                "accepted": self.opens_accepted,
                "declined": self.opens_declined,
            },
            "pool": self.pool.usage(),
            "stranded_ports": self.stranded_ports(),
            "switches": list(self.switches),
            "deliveries": {
                "total": len(self.deliveries),
                "delivered": sum(1 for d in self.deliveries if d.status == "delivered"),
                "delivered_stale": sum(
                    1
                    for d in self.deliveries
                    if d.status == "delivered" and not d.origin_open
                ),
                "cross_talk": sum(
                    1 for d in self.deliveries if d.status == "cross-talk"
                ),
                "dropped": sum(1 for d in self.deliveries if d.status == "dropped"),
            },
            "forward_stats": dict(self.a.stats),
            "reverse_stats": dict(self.b.stats),
            "view_rejections": {
                "forward": self.a.view.rejected,
                "reverse": self.b.view.rejected,
            },
            "links": {
                "forward->reverse": {
                    "sent": self.a.outbox.sent,
                    "delivered": self.a.outbox.delivered,
                },
                "reverse->forward": {
                    "sent": self.b.outbox.sent,
                    "delivered": self.b.outbox.delivered,
                },
            },
        }

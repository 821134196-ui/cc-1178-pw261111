"""Asynchronous, laggy replication of mapping state between the two instances.

Real deployments replicate ``(public_endpoint -> flow)`` entries from the
instance that made the allocation to the instance that has to undo the
translation on the way back.  The link is not synchronous: entries land after a
delay, and a divergent topology can reorder them.

Ordering is per *key* (the public endpoint) and is established by a pair
``(epoch, seq)``:

* ``seq``  — the sender's monotonically increasing sequence number.  A delayed
  entry with a lower ``seq`` than one already applied to the key is stale and
  is dropped (last-writer-wins at the sender).
* ``epoch`` — the mapping-owner epoch.  When delivery switches from one
  instance to the other, the new owner starts a higher epoch and everything
  still in flight from the previous owner is refused even if its ``seq`` is
  higher.  This is the "switch the mapping owner during sync" hazard.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional

from natlab.packet import FlowId, Slot

Op = Literal["add", "del"]


@dataclass(frozen=True)
class Entry:
    """One mapping event on the wire between instances."""

    op: Op
    slot: Slot
    flow: FlowId
    seq: int
    epoch: int = 0
    wire_gen: bool = True  # sender includes the generation in the payload

    @property
    def key(self) -> tuple[str, int]:
        return self.slot.key


@dataclass
class _Mapping:
    flow: FlowId
    slot: Slot
    seq: int
    epoch: int


class Replicator:
    """A directed, latency-bearing link carrying :class:`Entry` objects.

    ``latency`` and ``jitter`` are in abstract time units (1 unit == a scenario
    tick).  ``wire_gen=False`` models a deployment that does not (or cannot yet)
    put the generation in the replicated payload, which is what generation-based
    validation depends on.
    """

    def __init__(self, *, latency: float = 4.0, jitter: float = 0.0, seed: int = 0):
        if latency < 0:
            raise ValueError("latency must be >= 0")
        if jitter < 0:
            raise ValueError("jitter must be >= 0")
        self.latency = latency
        self.jitter = jitter
        self.seed = seed
        self._rng = _Rng(seed)
        self._queue: list[tuple[float, Entry]] = []
        self._seq = 0
        self.sent = 0
        self.delivered = 0

    # -- sending -----------------------------------------------------------
    def send(
        self,
        op: Op,
        slot: Slot,
        flow: FlowId,
        *,
        epoch: int,
        wire_gen: bool,
        now: float,
        version: Optional[int] = None,
    ) -> Entry:
        self._seq += 1
        entry = Entry(
            op=op,
            slot=slot,
            flow=flow,
            seq=self._seq,
            epoch=epoch,
            wire_gen=wire_gen,
        )
        delay = self.latency + (self._rng.uniform() * self.jitter if self.jitter else 0.0)
        self._queue.append((now + delay, entry))
        self.sent += 1
        return entry

    def pending(self) -> int:
        return len(self._queue)

    def next_arrival(self) -> Optional[float]:
        if not self._queue:
            return None
        return min(item[0] for item in self._queue)

    # -- receiving ---------------------------------------------------------
    def due(self, now: float) -> list[Entry]:
        """Pop every entry whose arrival time has come, ordered by arrival."""
        ready = [item for item in self._queue if item[0] <= now]
        self._queue = [item for item in self._queue if item[0] > now]
        ready.sort(key=lambda item: (item[0], item[1].seq))
        self.delivered += len(ready)
        return [entry for _, entry in ready]


class ReplicatedView:
    """What one instance believes about mappings, fed by a :class:`Replicator`.

    The view is keyed by public endpoint.  An ``add`` installs (or replaces) the
    owner of that key; a ``del`` removes the key only if the flow named in the
    entry is still the owner — a delayed delete for an evicted flow must never
    knock out the flow that has since taken the port.
    """

    def __init__(self) -> None:
        self._by_key: dict[tuple[str, int], _Mapping] = {}
        self._key_of_flow: dict[FlowId, tuple[str, int]] = {}
        self._epoch: dict[tuple[str, int], int] = {}
        self._epoch_floor = 0
        self.applied = 0
        self.rejected = 0
        self.last_epoch = 0

    # -- queries -----------------------------------------------------------
    def mapping(self, key: tuple[str, int]) -> Optional[_Mapping]:
        return self._by_key.get(key)

    def current(self) -> dict[tuple[str, int], _Mapping]:
        return dict(self._by_key)

    def owner_of(self, key: tuple[str, int], flow: FlowId) -> bool:
        current = self._by_key.get(key)
        return current is not None and current.flow == flow

    def flow_slot(self, flow: FlowId) -> Optional[Slot]:
        key = self._key_of_flow.get(flow)
        if key is None:
            return None
        current = self._by_key.get(key)
        if current is None or current.flow != flow:
            return None
        return current.slot

    def slot_gen(self, key: tuple[str, int]) -> Optional[int]:
        current = self._by_key.get(key)
        return None if current is None else current.slot.gen

    def epoch(self, key: tuple[str, int]) -> int:
        return self._epoch.get(key, 0)

    def fence(self, epoch: int) -> None:
        """Refuse everything from owners older than ``epoch``.

        Called when ownership changes hands.  Entries still in flight from the
        previous owner arrive with a lower epoch and are discarded even if
        their per-key ``seq`` is the highest seen, which is what stops an
        in-flight ``del`` from the old owner from evicting the new owner's
        mapping.
        """
        self._epoch_floor = max(self._epoch_floor, epoch)
        for key in self._epoch:
            self._epoch[key] = max(self._epoch[key], epoch)

    # -- application -------------------------------------------------------
    def apply(self, entry: Entry) -> bool:
        """Apply one replicated entry; return False if it was stale/refused."""
        key = entry.key
        if entry.epoch < self._epoch_floor:
            self.rejected += 1
            return False
        seen_epoch = self._epoch.get(key, 0)
        if entry.epoch < seen_epoch:
            self.rejected += 1
            return False
        current = self._by_key.get(key)
        if entry.epoch == seen_epoch and current is not None and entry.seq <= current.seq:
            self.rejected += 1
            return False

        self._epoch[key] = max(seen_epoch, entry.epoch)
        self.last_epoch = max(self.last_epoch, entry.epoch)

        if entry.op == "add":
            # The key has exactly one owner.  Replacing the owner evicts the
            # previous flow: its stale replies become unownable here.
            if current is not None:
                self._key_of_flow.pop(current.flow, None)
            gen = entry.slot.gen if entry.wire_gen else 0
            token = entry.slot.token if entry.wire_gen else 0
            slot = Slot(entry.slot.public_ip, entry.slot.public_port, gen, token)
            self._by_key[key] = _Mapping(entry.flow, slot, entry.seq, entry.epoch)
            self._key_of_flow[entry.flow] = key
            self.applied += 1
            return True

        # op == "del"
        if current is None or current.flow != entry.flow:
            # Either the key is already gone, or a newer flow owns it now.
            self.rejected += 1
            return False
        del self._by_key[key]
        self._key_of_flow.pop(entry.flow, None)
        self.applied += 1
        return True


class _Rng:
    """SplitMix64 — tiny, dependency-free, reproducible across Python builds."""

    def __init__(self, seed: int):
        self._state = (seed ^ 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF

    def next_u64(self) -> int:
        self._state = (self._state + 0x9E3779B97F4A7C15) & 0xFFFFFFFFFFFFFFFF
        z = self._state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & 0xFFFFFFFFFFFFFFFF
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & 0xFFFFFFFFFFFFFFFF
        return z ^ (z >> 31)

    def uniform(self) -> float:
        return self.next_u64() / float(1 << 64)

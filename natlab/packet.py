"""Flow identity, packets that carry it, and the shared port pool.

A *slot* is the wire token that crosses the NAT boundary: the public endpoint
``(public_ip, port)`` plus the generation the port was handed out under.  The
initiating side (forward instance) allocates a slot; the terminator (reverse
instance) only ever sees ``(public_ip, port)`` on the wire, plus whatever
generation stamp a policy decides to put in the packet.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

# RFC 1918 / RFC 6598 addresses are deliberately *not* used here: the lab must
# never be able to emit traffic for a real, routable endpoint by accident.
# All addresses below are reserved documentation ranges (RFC 5737 / RFC 3849).
DOC_NET = "192.0.2.0/24"  # TEST-NET-1 — private endpoint
DOC_PUB = "198.51.100.0/24"  # TEST-NET-2 — public endpoint
DOC_V6 = "2001:db8::/32"


@dataclass(frozen=True, order=True)
class FlowId:
    """Identifies one logical flow for its whole life, across both instances."""

    private_ip: str
    private_port: int
    peer_ip: str
    peer_port: int

    def __post_init__(self) -> None:
        if not (0 < self.private_port < 65536 and 0 < self.peer_port < 65536):
            raise ValueError(f"port out of range in {self!r}")


@dataclass(frozen=True)
class Packet:
    """A datagram as seen at one instance.

    ``gen`` is what makes a stale reply detectable: a reverse->forward reply
    carries the generation *as the reverse instance knew it*, so if the forward
    instance has since moved the port to a higher generation the packet is
    provably late.  ``None`` means "unknown" (a deployment that does not put
    generations on the wire, or a first packet).

    ``token`` is the end-to-end nonce the peer echoes back.  It is only present
    if the peer was told about the allocation; an *old* reply from a port's
    previous tenant carries that tenant's token, not the current one.
    """

    flow: FlowId
    payload: str
    private_ip: str
    private_port: int
    public_ip: str
    public_port: int
    gen: Optional[int] = None
    token: Optional[int] = None
    at: float = field(default=0.0, compare=False)

    def __post_init__(self) -> None:
        if not 0 < self.private_port < 65536:
            raise ValueError(f"bad private port {self.private_port}")
        if not 0 < self.public_port < 65536:
            raise ValueError(f"bad public port {self.public_port}")


@dataclass(frozen=True)
class Slot:
    """One allocation of a public endpoint to a flow.

    ``gen``    — per-port reuse counter.  A later allocation of the same port
                 always has a strictly larger generation, which is what lets
                 the forward instance tell "this reply belongs to the previous
                 tenant of port P" apart from "it belongs to the current one".

    ``token``  — an opaque, per-allocation nonce handed to the peer and echoed
                 back in replies (a stand-in for a TCP ISN / QUIC connection
                 ID / IPsec SPI).  It is *not* derivable from the port, so a
                 peer reply carrying an old token cannot be mistaken for a new
                 flow's traffic.  Replication may or may not carry it; the
                 generation check only works when it does.
    """

    public_ip: str
    public_port: int
    gen: int
    token: int

    @property
    def key(self) -> tuple[str, int]:
        return (self.public_ip, self.public_port)


class PoolExhausted(RuntimeError):
    """Raised when the pool has nothing allocatable, including parked slots."""


class PortPool:
    """A deliberately small pool of public ports on one public IP.

    Two transitions matter for this lab:

    * :meth:`release` — the port is gone immediately and may be handed out by
      the next :meth:`acquire` (this is the "port recycles early" case).
    * :meth:`park` — the port is still held by the previous flow (the
      hold-then-release reservation) and cannot be handed out until the holder
      is released.

    Allocation is deterministic (FIFO over recycled ports, then fresh ports)
    so a seeded run replays identically.  Every allocation of a port carries a
    strictly higher generation than the previous one.
    """

    def __init__(
        self,
        public_ip: str,
        size: int,
        *,
        first_port: int = 40000,
        gen_start: int = 7,
    ):
        if size <= 0:
            raise ValueError("pool size must be positive")
        if not 0 < first_port or first_port + size - 1 > 65535:
            raise ValueError("pool ports out of range")
        self.public_ip = public_ip
        self.size = size
        self.gen_start = gen_start
        self._first_port = first_port
        self._next_port = first_port
        self._next_token = 0
        self._free: list[int] = []
        self._allocs: dict[int, Slot] = {}
        self._last_gen: dict[int, int] = {}
        self._parked: dict[int, str] = {}

    # -- inventory ---------------------------------------------------------
    @property
    def free(self) -> list[int]:
        return list(self._free)

    @property
    def allocated(self) -> dict[int, Slot]:
        return dict(self._allocs)

    @property
    def parked(self) -> dict[int, str]:
        return dict(self._parked)

    def usage(self) -> dict[str, int]:
        return {
            "size": self.size,
            "free": self.size - len(self._allocs) - len(self._parked),
            "allocated": len(self._allocs),
            "parked": len(self._parked),
        }

    # -- lifecycle ---------------------------------------------------------
    def _next_gen(self, port: int) -> int:
        gen = self._last_gen.get(port, self.gen_start - 1) + 1
        self._last_gen[port] = gen
        return gen

    def _mint_token(self) -> int:
        self._next_token += 1
        return self._next_token * 0x9E3779B97F4A7C15 & 0xFFFFFFFFFFFFFFFF

    def acquire(self, flow: FlowId) -> Slot:
        if self._free:
            port = self._free.pop(0)
        elif self._next_port < self._first_port + self.size:
            port = self._next_port
            self._next_port += 1
        else:
            raise PoolExhausted(
                f"pool {self.public_ip} exhausted ({self.size} ports: "
                f"{len(self._allocs)} allocated, {len(self._parked)} parked)"
            )
        slot = Slot(self.public_ip, port, self._next_gen(port), self._mint_token())
        self._allocs[port] = slot
        return slot

    def release(self, port: int) -> Optional[Slot]:
        """Drop the allocation and make the port immediately reusable."""
        slot = self._allocs.pop(port, None)
        if slot is not None and port not in self._free:
            self._free.append(port)
        return slot

    def park(self, port: int, reason: str) -> None:
        """Keep the port out of circulation until :meth:`unpark`.

        Parking removes the allocation: the hold policy copies the mapping
        into its own reservation table so an *undecided* reply can still be
        recognised, without the pool still treating the flow as live.
        """
        self._allocs.pop(port, None)
        if port in self._free:
            self._free.remove(port)
        self._parked[port] = reason

    def unpark(self, port: int) -> Optional[str]:
        reason = self._parked.pop(port, None)
        if reason is not None and port not in self._free:
            self._free.append(port)
        return reason

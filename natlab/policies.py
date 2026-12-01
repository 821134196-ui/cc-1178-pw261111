"""Port-reuse policies under test.

Two policies answer different halves of the same problem:

* who may take a public port once its previous tenant lets go — the holder
  keeps the port reserved until it is sure no reply can still be in flight
  (``hold``), or it frees it immediately and relies on a bump in the mapping
  generation to spot stale replies (``quick``);
* whether the generation can be trusted at all.  ``wire_identifiers`` models a
  deployment that stamps the allocation's generation and a per-allocation
  token into the traffic and into replicated payloads (greenfield).  When the
  control plane is brownfield, neither travels, so a reply cannot be tied to
  the incarnation that sent it, and the fast path must not be taken.

A third policy, :class:`TrustingReuse`, is a *positive control*: it keys
translations on the public endpoint alone.  It is deliberately unsafe and is
never recommended; the lab uses it only to prove that the harness detects a
reply crossing into a different flow.
"""

from __future__ import annotations


class PolicyBase:
    kind = "base"
    brownfield = False
    unsafe_demo = False

    @property
    def name(self) -> str:
        suffix = "brownfield" if self.brownfield else "greenfield"
        return f"{self.kind}-{suffix}"

    # -- wire properties ---------------------------------------------------
    def wire_identifiers(self) -> bool:
        """Do requests and replicated payloads carry gen + token?"""
        return not self.brownfield

    def checks_identifiers(self) -> bool:
        """Does the terminating instance validate gen/token on arrival?"""
        return not self.brownfield and not self.unsafe_demo

    def accepts_unverifiable(self) -> bool:
        """Accept a reply that carries no gen/token at all?"""
        return self.unsafe_demo

    # -- port lifecycle ----------------------------------------------------
    def reuse_immediately(self) -> bool:
        """Release the port to the pool as soon as the flow closes?"""
        return False

    def hold_ticks(self) -> float:
        """How long a closed port is reserved when it is not reused at once."""
        return 45.0

    def describe(self) -> str:
        bits = [
            "immediate-reuse" if self.reuse_immediately() else "hold-then-release",
            "ids-on-wire" if self.wire_identifiers() else "no-ids-on-wire",
            "verify-ids" if self.checks_identifiers() else "port-keyed-only",
        ]
        if self.unsafe_demo:
            bits.append("UNSAFE-CONTROL")
        return f"{self.name}: " + ", ".join(bits)


class HoldThenRelease(PolicyBase):
    """Keep a closed port reserved for ``hold`` ticks before it is reusable.

    During the reservation the mapping is parked: the port is not handed to
    another flow, and a late reply for the previous tenant is still routed to
    that tenant (it is a *drain*, not a leak).  Once the hold expires the
    reservation is dropped and the port returns to the pool, on the bet that
    the peer has gone quiet.

    The bet is only as good as the hold window.  A reply that arrives after
    the port has been reissued is indistinguishable from the new tenant's
    traffic when no generation travels on the wire, which is why this policy
    is safe against leaks only *within* the hold horizon unless identifiers
    are on the wire.
    """

    kind = "hold"

    def __init__(self, hold: float = 45.0, brownfield: bool = False):
        self.hold = float(hold)
        self.brownfield = brownfield

    def hold_ticks(self) -> float:
        return self.hold

    def accepts_unverifiable(self) -> bool:
        # After a completed hold the port is presumed quiescent; the policy
        # accepts generation-less replies on that presumption.
        return True

    def __repr__(self) -> str:
        return f"HoldThenRelease(hold={self.hold:g}, {self.name})"


class GenerationQuickReuse(PolicyBase):
    """Free the port at once; a bumped generation invalidates stale replies.

    This is only sound when the generation (and the per-allocation token) are
    on the wire.  On a brownfield control plane they are not, so this policy
    refuses to hand a port to a new flow: it parks the old mapping for the
    hold window instead, i.e. it degrades to hold-then-release.  It reports
    that degradation through :meth:`degraded` so callers can see the capacity
    cost rather than a silent change of semantics.
    """

    kind = "quick"

    def __init__(self, brownfield: bool = False, hold: float = 45.0):
        self.brownfield = brownfield
        self.hold = float(hold)

    def reuse_immediately(self) -> bool:
        return not self.brownfield

    def hold_ticks(self) -> float:
        return self.hold

    def accepts_unverifiable(self) -> bool:
        # Only reachable while degraded; the fast path itself always verifies.
        return self.brownfield

    def degraded(self) -> bool:
        return self.brownfield

    def __repr__(self) -> str:
        return f"GenerationQuickReuse({self.name})"


class TrustingReuse(PolicyBase):
    """Unsafe positive control: translation keyed on the public endpoint only.

    The previous tenant's port is reissued at once and no identifier is
    checked.  A late reply is then translated to whoever holds the port now.
    """

    kind = "trusting"
    unsafe_demo = True

    def __init__(self, brownfield: bool = False):
        self.brownfield = brownfield

    def checks_identifiers(self) -> bool:
        return False

    def accepts_unverifiable(self) -> bool:
        return True

    def reuse_immediately(self) -> bool:
        return True

    def hold_ticks(self) -> float:
        return 0.0

    def __repr__(self) -> str:
        return f"TrustingReuse({self.name})"


HOLD = HoldThenRelease()
QUICK = GenerationQuickReuse()


def by_name(name: str, *, brownfield: bool = False) -> PolicyBase:
    name = name.lower()
    if name in ("hold", "hold-then-release"):
        return HoldThenRelease(brownfield=brownfield)
    if name in ("quick", "quick-reuse", "generation"):
        return GenerationQuickReuse(brownfield=brownfield)
    if name == "trusting":
        return TrustingReuse(brownfield=brownfield)
    raise ValueError(f"unknown policy {name!r}")


def greenfield(policy: str | PolicyBase) -> PolicyBase:
    return _with_flavour(policy, brownfield=False)


def brownfield(policy: str | PolicyBase) -> PolicyBase:
    return _with_flavour(policy, brownfield=True)


def _with_flavour(policy: str | PolicyBase, *, brownfield: bool) -> PolicyBase:
    if isinstance(policy, str):
        return by_name(policy, brownfield=brownfield)
    if isinstance(policy, HoldThenRelease):
        return HoldThenRelease(hold=policy.hold, brownfield=brownfield)
    if isinstance(policy, GenerationQuickReuse):
        return GenerationQuickReuse(brownfield=brownfield, hold=policy.hold)
    if isinstance(policy, TrustingReuse):
        return TrustingReuse(brownfield=brownfield)
    raise TypeError(f"cannot re-flavour {policy!r}")

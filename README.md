# natlab — address rewriting and packet replay for pointwise NAT delivery

A small, dependency-free lab for a specific production hazard: the forward
request and the return reply traverse **different NAT instances**, the mapping
between them is replicated with lag, and a public port can be recycled while a
reply for its previous tenant is still in the network.

Everything runs in one process and emits no traffic. All addresses come from
documentation ranges (`192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`) and
`Routers` refuses anything else, so the lab cannot be pointed at a real host.

## What is modelled

| Piece | Where |
| --- | --- |
| Two instances, forward and reverse, with one mapping owner at a time | `natlab/harness.py` |
| Async, laggy mapping replication with epoch fencing | `natlab/replicator.py` |
| Small port pool with immediate release vs. reservation (park) | `natlab/packet.py` |
| `hold-then-release` and `generation-quick-reuse` policies | `natlab/policies.py` |
| Stale-reply / owner-switch / divergent-control-plane timelines | `natlab/scenario.py`, `natlab/topology.py` |
| Small-pool acceptance rate and latency | `natlab/load.py` |
| JSON replay scripts with frozen wire identifiers | `natlab/replay.py` |

Two wire identifiers distinguish a port's incarnations: a per-port
**generation** (strictly increasing on reuse) and a per-allocation **token**
(the stand-in for a TCP ISN / QUIC connection ID). Both travel in the request
and in replicated payloads *only* on a greenfield control plane. On a
brownfield control plane (`wire_identifiers: false`) they do not travel, and
the fast path is required to fail closed instead of guessing.

## Running it

```sh
python3 -m unittest discover -s tests -t .      # 73 tests
python3 -m natlab.cli                            # all four reports
python3 -m natlab.cli load --pool 4 --ticks 300
python3 -m natlab.cli --json                     # machine-readable
python3 -m natlab.replay_cli examples/stale_reply.replay.json
```

No third-party packages are required; Python 3.10+.

## Results

### 1. A port is recycled under a captive reply

Flow A closes at tick 10; its port is reissued to B at tick 12 and to C at
tick 60. A's replies were captured on the wire and are replayed at ticks 30
and 90. Replies land on the non-owning instance, so routing uses only the
replicated mapping.

```
policy               port A  port B  port C  B reused A  C reused A  late reply @30        late reply @90        cross-talk
hold-greenfield      40000   40001   40000   no          yes         delivered/verified    dropped/stale-token   0
quick-greenfield     40000   40000   40000   yes         yes         dropped/stale-token   dropped/stale-token   0
trusting-greenfield  40000   40000   40000   yes         yes         cross-talk/unchecked  cross-talk/unchecked  2
hold-brownfield      40000   40001   40000   no          yes         delivered/unchecked   cross-talk/unchecked  1
quick-brownfield     40000   40001   40000   no          yes         delivered/unchecked   cross-talk/unchecked  1
trusting-brownfield  40000   40000   40000   yes         yes         cross-talk/unchecked  cross-talk/unchecked  2
```

Read it as:

* **hold (greenfield)** keeps the port out of circulation. A's reply at tick
  30 is correctly *delivered to A* — inside its reservation that is the right
  answer, not a leak. By tick 90 the reservation is gone and identifiers catch
  the stale packet.
* **quick (greenfield)** reissues at once and bumps the generation. The reply
  never crosses into B or C; it is dropped on `stale-token`.
* **trusting** is a positive control, not a recommendation: it keys on the
  public endpoint and delivers both of A's replies to whoever holds the port —
  two genuine cross-talk events.
* **brownfield** shows why "quick" may not be adopted blindly. With no
  identifiers on the wire, reuse at tick 12 would be indistinguishable from a
  live flow, so quick degrades to hold semantics — and even hold leaks after
  its window (the tick-90 `cross-talk`): a reservation bounds the damage, it
  does not eliminate it.

### 2. Mapping ownership switches while the first mapping is still in flight

The new owner adopts only what it has replicated (nothing, here) and fences
everything from the previous owner's epoch.

```
policy               epoch  adopted  lost-local  stranded  orphan  diverged  old reply               new reply            cross-talk
hold-greenfield      2      0        0           40000     0       0         dropped/not-replicated  delivered/verified   0
quick-greenfield     2      0        0           -         0       0         dropped/stale-token     delivered/verified   0
trusting-greenfield  2      0        0           -         0       0         cross-talk/unchecked    delivered/unchecked  1
hold-brownfield      2      0        0           40000     0       0         dropped/not-replicated  delivered/unchecked  0
quick-brownfield     2      0        0           40000     0       0         dropped/not-replicated  delivered/unchecked  0
trusting-brownfield  2      0        0           -         0       0         cross-talk/unchecked    delivered/unchecked  1
```

The trade shows up in `stranded`: hold's reservation lives on the demoted
instance and its expiry is queued there, so port 40000 is never returned to
the pool — the switch leaks capacity. Quick has already released the port, so
nothing is stranded. Both stay leak-free on a greenfield control plane because
the reply's identifiers no longer match whatever the demoted instance still
remembers (or its view was fenced entirely).

### 3. A divergent control plane claims the wrong owner

Both flows hold live ports, but the reverse instance is told that B owns A's
endpoint. The reply for A lands on the reverse instance, which resolves it to
B — and then has to decide whether to believe that.

```
policy               origin           status      reason       delivered_to     cross-talk
hold-greenfield      192.0.2.20:5555  dropped     stale-token  -                0
quick-greenfield     192.0.2.20:5555  dropped     stale-token  -                0
trusting-greenfield  192.0.2.20:5555  cross-talk  unchecked    192.0.2.21:5556  1
hold-brownfield      192.0.2.20:5555  cross-talk  unchecked    192.0.2.21:5556  1
quick-brownfield     192.0.2.20:5555  cross-talk  unchecked    192.0.2.21:5556  1
trusting-brownfield  192.0.2.20:5555  cross-talk  unchecked    192.0.2.21:5556  1
```

Greenfield policies consult the claimed owner's slot and find a different
token, so the packet is refused even though the control plane insists B owns
it. Brownfield cannot check anything, so the divergent claim becomes a real
cross-talk event — the same failure the unsafe control demonstrates, reached
without anyone disabling validation on purpose.

### 4. A small pool: acceptance rate and latency

Two-port pool, 240 ticks, 50 % of accepted flows also leave a stale reply 30
ticks after they close. `setup` is arrival → port assignment; `service` is
arrival → reply delivered.

```
policy               offered  accepted  rate   attempts  exhausted  setup p50  setup p95  service p95  cross-talk  stale
hold-greenfield      33       8         24.2%  1146      1138       37.48      40.85      49.85        0           7
quick-greenfield     34       31        91.2%  320       289        9.79       15.03      24.03        0           17
trusting-greenfield  34       31        91.2%  320       289        9.79       15.03      24.03        17          17
hold-brownfield      33       8         24.2%  1146      1138       37.48      40.85      49.85        0           7
quick-brownfield     33       8         24.2%  1146      1138       37.48      40.85      49.85        0           7
trusting-brownfield  34       31        91.2%  320       289        9.79       15.03      24.03        17          17
```

On a port-constrained pool, holding a port for the whole hold window is what
starves it: hold accepts 8 of 33 flows with ~37-tick median setup, while quick
accepts 31 of 34 with ~10-tick median and zero cross-talk. Brownfield quick is
*identical to hold* — the safety degradation is real capacity loss, measured
rather than hand-waved. Trusting matches quick's throughput and leaks 17
packets, which is the point of keeping it as a control only.

## Replay scripts

`natlab/replay.py` replays an ordered JSON timeline. `reply` steps may pin
`gen`/`token` (including `null`), which is how a packet captured before a port
moved can be re-injected verbatim:

```json
{"at": 0,  "op": "reply", "id": "a-late", "request": "a", "arrival": 30, "gen": 7, "token": null}
```

`python3 -m natlab.replay_cli examples/stale_reply.replay.json` prints one row
per return-path packet with its verdict (`delivered` / `dropped` /
`cross-talk`) and the reason (`verified`, `stale-token`, `stale-gen`,
`not-replicated`, `divergent-claim-without-slot`, …).

## Design notes

* **Pointwise delivery.** A reply always lands on the instance that does not
  own the mapping, so a fresh mapping that has not replicated yet is genuinely
  unusable on the return path. That is why `b-reply` in the scenarios is
  delayed past one link latency.
* **One owner per public endpoint.** A replicated `add` for a key evicts the
  previous flow; a delayed `del` for an evicted flow cannot remove the new
  tenant's mapping (`ReplicatedView.apply`).
* **Epoch fencing.** Ownership changes bump the epoch; entries still in flight
  from the old owner are refused even with a higher sequence number.
* **Determinism.** Time is a discrete, priority-ordered event queue; the RNG
  is SplitMix64 with an explicit seed. The reports and tests are byte-stable.
* **Fail-closed is measurable.** A brownfield quick-reuse owner refuses to
  reuse a port it cannot verify and parks it instead; the load table shows the
  resulting acceptance-rate hit rather than hiding it.

## Not modelled

Retransmission, fragmentation and actual packet bytes. The reply path is
one-way latency with no loss/duplication (deterministic by design); adding a
loss model is a small change to `Replicator.due`.

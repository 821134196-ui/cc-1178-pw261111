from __future__ import annotations

import unittest

from natlab.harness import Simulation
from natlab.packet import FlowId
from natlab.policies import TrustingReuse, brownfield, greenfield
from natlab.scenario import divergent_claim, policy_matrix
from natlab.topology import DivergentTopology, Inconsistency, Link, Topology

A = FlowId("192.0.2.20", 5555, "203.0.113.90", 443)
B = FlowId("192.0.2.21", 5556, "203.0.113.91", 443)


class TopologyTests(unittest.TestCase):
    def test_base_topology_never_claims(self):
        topo = Topology()
        self.assertIsNone(topo.reverse_link())
        self.assertIsNone(topo.claimed_owner(("198.51.100.7", 40000), 5.0))

    def test_inconsistency_window_is_half_open(self):
        win = Inconsistency(("198.51.100.7", 40000), B, start=10.0, span=5.0)
        self.assertFalse(win.active(9.999))
        self.assertTrue(win.active(10.0))
        self.assertTrue(win.active(14.999))
        self.assertFalse(win.active(15.0))

    def test_divergent_topology_reports_windows_and_link(self):
        win = Inconsistency(("198.51.100.7", 40000), B, start=0.0, span=10.0)
        link = Link(latency=3.0)
        topo = DivergentTopology([win], link=link)
        self.assertEqual(topo.name, "divergent")
        self.assertEqual(topo.reverse_link(), link)
        self.assertEqual(topo.claimed_owner(("198.51.100.7", 40000), 5.0), B)

    def test_agreement_scheduler_records_windows(self):
        win = Inconsistency(("198.51.100.7", 40000), B, start=1.0, span=2.0)
        topo = DivergentTopology([win])
        from natlab.topology import AgreementScheduler

        sched = AgreementScheduler(topo)
        key = ("198.51.100.7", 40000)
        self.assertIsNone(sched.claim(key, 0.0))
        self.assertEqual(sched.claim(key, 1.5), B)
        self.assertIsNone(sched.claim(key, 3.5))
        self.assertEqual(len(sched.windows()), 1)
        self.assertEqual(sched.disagreement_ratio(), 1 / 3)
        sched.finish(10.0)

    def test_routers_reject_non_documentation_addresses(self):
        from natlab.topology import Routers

        with self.assertRaises(ValueError):
            Routers(private_prefix="10.0.0")
        with self.assertRaises(ValueError):
            Routers(public_ip="8.8.8.8")
        routers = Routers()
        self.assertEqual(routers.private_ip(7), "192.0.2.7")


class DivergenceScenarioTests(unittest.TestCase):
    def _sim(self, policy):
        sim = Simulation(policy, pool_size=2, sync=Link(latency=6.0), seed=23)
        sim.request(A, "a-request", label="a")
        sim.request(B, "b-request", label="b")
        key = sim.owner.live[A].key
        sim.topology = DivergentTopology(
            [Inconsistency(key, B, start=0.0, span=1000.0)], link=Link(latency=6.0)
        )
        sim.agreement.topology = sim.topology
        sim.reply("a", "a-reply", delay=10)
        sim.advance(20)
        sim.finish()
        return sim

    def test_greenfield_rejects_the_wrong_owner_on_token(self):
        for policy in (greenfield("quick"), greenfield("hold")):
            with self.subTest(policy=policy.name):
                sim = self._sim(policy)
                reply = sim.by_reply["a-reply"]
                self.assertEqual(reply.status, "dropped")
                self.assertEqual(reply.reason, "stale-token")

    def test_brownfield_cannot_tell_and_delivers_to_the_wrong_flow(self):
        for policy in (brownfield("quick"), brownfield("hold")):
            with self.subTest(policy=policy.name):
                sim = self._sim(policy)
                reply = sim.by_reply["a-reply"]
                self.assertEqual(reply.status, "cross-talk")
                self.assertIs(reply.delivered_to, B)

    def test_unsafe_control_also_cross_talks(self):
        sim = self._sim(TrustingReuse())
        self.assertEqual(sim.by_reply["a-reply"].status, "cross-talk")

    def test_claimed_owner_without_a_slot_is_refused(self):
        sim = Simulation(greenfield("quick"), pool_size=2, sync=Link(latency=6.0), seed=23)
        sim.request(A, "a-request", label="a")
        key = sim.owner.live[A].key
        ghost = FlowId("192.0.2.99", 6000, "203.0.113.99", 443)
        sim.topology = DivergentTopology([Inconsistency(key, ghost, 0.0, 1000.0)])
        sim.agreement.topology = sim.topology
        sim.reply("a", "a-reply", delay=10)
        sim.advance(20)
        sim.finish()
        reply = sim.by_reply["a-reply"]
        self.assertEqual(reply.status, "dropped")
        self.assertEqual(reply.reason, "divergent-claim-without-slot")

    def test_scenario_rows_match_matrix(self):
        for wire in (True, False):
            for policy in policy_matrix(wire_identifiers=wire):
                with self.subTest(policy=policy.name):
                    row = divergent_claim(policy)
                    self.assertEqual(row["policy"], policy.name)
                    expected = 1 if not policy.wire_identifiers() or policy.unsafe_demo else 0
                    self.assertEqual(row["cross_talk"], expected)


if __name__ == "__main__":
    unittest.main()

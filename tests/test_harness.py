from __future__ import annotations

import unittest

from natlab.harness import Delivery, Simulation
from natlab.packet import FlowId
from natlab.policies import TrustingReuse, greenfield
from natlab.topology import Link

A = FlowId("192.0.2.20", 5555, "203.0.113.90", 443)
B = FlowId("192.0.2.21", 5556, "203.0.113.91", 443)


class SimulationTests(unittest.TestCase):
    def setUp(self):
        self.sim = Simulation(greenfield("quick"), pool_size=2, sync=Link(latency=2.0), seed=1)

    def test_request_records_wire_values(self):
        pkt = self.sim.request(A, "hello")
        self.assertEqual(pkt.gen, self.sim.owner.live[A].gen)
        self.assertEqual(pkt.token, self.sim.owner.live[A].token)

    def test_clock_cannot_move_backwards(self):
        self.sim.advance(10)
        with self.assertRaises(ValueError):
            self.sim.advance(9)

    def test_replication_reaches_peer_after_latency(self):
        self.sim.request(A, "hello")
        self.assertEqual(self.sim.b.view.current(), {})
        self.sim.advance(2)
        self.assertEqual(len(self.sim.b.view.current()), 1)

    def test_reply_is_routed_by_public_port_only(self):
        self.sim.request(A, "hello")
        pkt = self.sim.reply("hello", "reply", delay=3)
        self.sim.advance(5)
        self.assertEqual(len(self.sim.deliveries), 1)
        d = self.sim.deliveries[0]
        self.assertEqual(d.status, "delivered")
        self.assertIs(d.delivered_to, A)

    def test_same_slot_reassigned_only_after_close(self):
        self.sim.request(A, "a")
        slot_a = self.sim.owner.live[A]
        self.sim.close(A)
        self.sim.request(B, "b")
        slot_b = self.sim.owner.live[B]
        self.assertEqual(slot_a.key, slot_b.key)
        self.assertGreater(slot_b.gen, slot_a.gen)

    def test_cross_talk_is_detected_for_unsafe_policy(self):
        sim = Simulation(TrustingReuse(), pool_size=2, sync=Link(latency=2.0), seed=1)
        sim.request(A, "a", label="a")
        slot_a = sim.owner.live[A]
        sim.reply("a", "a-late", at=50)
        sim.advance(5)
        sim.close(A)
        sim.advance(6)
        sim.request(B, "b", label="b")
        self.assertEqual(sim.owner.live[B].key, slot_a.key)
        sim.advance(60)
        sim.finish()
        late = sim.by_reply["a-late"]
        self.assertEqual(late.status, "cross-talk")
        self.assertIs(late.delivered_to, B)

    def test_switch_owner_demotes_and_promotes(self):
        self.sim.request(A, "a")
        self.sim.advance(5)
        self.sim.switch_owner()
        self.assertIs(self.sim.owner, self.sim.b)
        self.assertFalse(self.sim.a.authoritative)
        self.assertEqual(self.sim.owner.epoch, 2)
        # The reverse instance had replicated A's mapping by tick 5 and adopts it.
        self.assertIn(A, self.sim.owner.live)

    def test_switch_before_replication_adopts_nothing(self):
        self.sim.request(A, "a")
        self.sim.switch_owner()
        self.assertEqual(self.sim.owner.live, {})
        self.assertEqual(self.sim.failover_losses[-1]["adopted"], 0)
        # The in-flight add (epoch 1) must not resurrect the mapping.
        self.sim.advance(10)
        self.assertEqual(self.sim.owner.live, {})

    def test_stranded_ports_reported_after_hold_policy_switch(self):
        sim = Simulation(greenfield("hold"), pool_size=2, sync=Link(latency=6.0), seed=2)
        sim.request(A, "a")
        sim.advance(2)
        sim.close(A)
        sim.advance(3)
        sim.switch_owner()
        self.assertEqual(sim.stranded_ports(), [40000])

    def test_switch_snapshot_replicates_live_mappings(self):
        self.sim.request(A, "a")
        self.sim.advance(5)
        self.sim.request(B, "b")
        # B's add needs a full link latency to reach the view.
        self.sim.advance(10)
        self.sim.switch_owner()
        self.assertEqual(set(self.sim.owner.live), {A, B})
        self.sim.finish()
        # The new owner's snapshot republishes them to the demoted instance.
        self.assertEqual(set(self.sim.other.view.current()), {
            (self.sim.owner.live[A].public_ip, self.sim.owner.live[A].public_port),
            (self.sim.owner.live[B].public_ip, self.sim.owner.live[B].public_port),
        })


class DeliveryTests(unittest.TestCase):
    def test_latency_property(self):
        d = Delivery("r", A, A, "delivered", "verified", at=10.0, sent_at=4.0, origin_open=True, instance="x")
        self.assertEqual(d.latency, 6.0)
        self.assertTrue(d.ok)


if __name__ == "__main__":
    unittest.main()

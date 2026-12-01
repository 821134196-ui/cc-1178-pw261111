from __future__ import annotations

import unittest

from natlab.packet import FlowId, Slot
from natlab.replicator import Entry, ReplicatedView, Replicator

A = FlowId("192.0.2.20", 5555, "203.0.113.90", 443)
B = FlowId("192.0.2.21", 5556, "203.0.113.91", 443)
SLOT_7 = Slot("198.51.100.7", 40000, 7, 100)
SLOT_8 = Slot("198.51.100.7", 40000, 8, 200)


def entry(op, slot, flow, seq, epoch=1, wire_gen=True):
    return Entry(op=op, slot=slot, flow=flow, seq=seq, epoch=epoch, wire_gen=wire_gen)


class ReplicatorTests(unittest.TestCase):
    def test_delivery_respects_latency(self):
        rep = Replicator(latency=6.0, seed=1)
        rep.send("add", SLOT_7, A, epoch=1, wire_gen=True, now=0)
        self.assertEqual(rep.due(5.9), [])
        delivered = rep.due(6.0)
        self.assertEqual(len(delivered), 1)
        self.assertEqual(rep.sent, 1)
        self.assertEqual(rep.delivered, 1)

    def test_jitter_never_delivers_early(self):
        rep = Replicator(latency=4.0, jitter=3.0, seed=2)
        for i in range(50):
            rep.send("add", SLOT_7, A, epoch=1, wire_gen=True, now=0)
        self.assertEqual(rep.due(3.999), [])
        self.assertEqual(len(rep.due(7.0)), 50)

    def test_next_arrival_is_monotone(self):
        rep = Replicator(latency=3.0)
        rep.send("add", SLOT_7, A, epoch=1, wire_gen=True, now=0)
        rep.send("add", SLOT_8, A, epoch=1, wire_gen=True, now=1)
        self.assertEqual(rep.next_arrival(), 3.0)
        rep.due(3.0)
        self.assertEqual(rep.next_arrival(), 4.0)


class ReplicatedViewTests(unittest.TestCase):
    def test_add_installs_owner_and_generation(self):
        view = ReplicatedView()
        self.assertTrue(view.apply(entry("add", SLOT_7, A, seq=1)))
        self.assertTrue(view.owner_of(SLOT_7.key, A))
        self.assertEqual(view.slot_gen(SLOT_7.key), 7)
        self.assertEqual(view.flow_slot(A), SLOT_7)

    def test_key_has_one_owner_and_replacement_evicts_previous(self):
        view = ReplicatedView()
        view.apply(entry("add", SLOT_7, A, seq=1))
        view.apply(entry("add", SLOT_8, B, seq=2))
        self.assertTrue(view.owner_of(SLOT_8.key, B))
        self.assertIsNone(view.flow_slot(A))
        self.assertFalse(view.owner_of(SLOT_8.key, A))

    def test_delayed_delete_cannot_evict_new_tenant(self):
        view = ReplicatedView()
        view.apply(entry("add", SLOT_7, A, seq=1))
        view.apply(entry("add", SLOT_8, B, seq=2))
        # A's delete was sent before B's add and arrives after it.
        stale_delete = entry("del", SLOT_7, A, seq=2, epoch=1)
        self.assertFalse(view.apply(stale_delete))
        self.assertTrue(view.owner_of(SLOT_8.key, B))

    def test_older_seq_is_refused(self):
        view = ReplicatedView()
        view.apply(entry("add", SLOT_8, B, seq=5))
        self.assertFalse(view.apply(entry("add", SLOT_7, A, seq=4)))
        self.assertTrue(view.owner_of(SLOT_8.key, B))

    def test_epoch_fence_refuses_old_owner_even_with_higher_seq(self):
        view = ReplicatedView()
        view.fence(2)
        self.assertFalse(view.apply(entry("add", SLOT_7, A, seq=99, epoch=1)))
        self.assertTrue(view.apply(entry("add", SLOT_8, B, seq=1, epoch=2)))

    def test_brownfield_payload_does_not_carry_generation(self):
        view = ReplicatedView()
        view.apply(entry("add", SLOT_7, A, seq=1, wire_gen=False))
        self.assertEqual(view.slot_gen(SLOT_7.key), 0)
        self.assertFalse(view.owner_of(SLOT_7.key, A) and view.slot_gen(SLOT_7.key) == 7)

    def test_rejected_counter(self):
        view = ReplicatedView()
        view.apply(entry("add", SLOT_7, A, seq=2))
        view.apply(entry("add", SLOT_7, A, seq=1))
        self.assertEqual(view.rejected, 1)
        self.assertEqual(view.applied, 1)


if __name__ == "__main__":
    unittest.main()

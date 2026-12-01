from __future__ import annotations

import unittest

from natlab.packet import FlowId, PoolExhausted, PortPool, Slot


def flow(n: int) -> FlowId:
    return FlowId(f"192.0.2.{n}", 5000 + n, "203.0.113.90", 443)


class PortPoolTests(unittest.TestCase):
    def test_allocations_are_deterministic_and_distinct(self):
        pool = PortPool("198.51.100.7", 3, first_port=40000)
        slots = [pool.acquire(flow(i)) for i in range(3)]
        self.assertEqual([s.public_port for s in slots], [40000, 40001, 40002])
        self.assertEqual(len({s.token for s in slots}), 3)

    def test_exhaustion(self):
        pool = PortPool("198.51.100.7", 1)
        pool.acquire(flow(1))
        with self.assertRaises(PoolExhausted):
            pool.acquire(flow(2))

    def test_generation_bumps_on_every_reuse(self):
        pool = PortPool("198.51.100.7", 1, first_port=40000, gen_start=7)
        first = pool.acquire(flow(1))
        pool.release(first.public_port)
        second = pool.acquire(flow(2))
        pool.release(second.public_port)
        third = pool.acquire(flow(3))
        self.assertEqual(first.public_port, second.public_port)
        self.assertEqual([first.gen, second.gen, third.gen], [7, 8, 9])
        self.assertNotEqual(first.token, second.token)

    def test_park_keeps_port_out_of_circulation(self):
        pool = PortPool("198.51.100.7", 2, first_port=40000)
        a = pool.acquire(flow(1))
        pool.park(a.public_port, "hold")
        self.assertEqual(pool.usage(), {"size": 2, "free": 1, "allocated": 0, "parked": 1})
        b = pool.acquire(flow(2))
        self.assertNotEqual(a.public_port, b.public_port)
        pool.unpark(a.public_port)
        c = pool.acquire(flow(3))
        self.assertEqual(c.public_port, a.public_port)
        self.assertGreater(c.gen, a.gen)

    def test_park_counts_toward_exhaustion(self):
        pool = PortPool("198.51.100.7", 1)
        a = pool.acquire(flow(1))
        pool.park(a.public_port, "hold")
        with self.assertRaises(PoolExhausted):
            pool.acquire(flow(2))

    def test_release_of_unknown_port_is_noop(self):
        pool = PortPool("198.51.100.7", 1)
        self.assertIsNone(pool.release(40000))
        self.assertEqual(pool.usage()["free"], 1)

    def test_slot_key(self):
        slot = Slot("198.51.100.7", 40000, 1, 2)
        self.assertEqual(slot.key, ("198.51.100.7", 40000))


if __name__ == "__main__":
    unittest.main()

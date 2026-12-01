from __future__ import annotations

import unittest

from natlab.policies import (
    GenerationQuickReuse,
    HoldThenRelease,
    TrustingReuse,
    brownfield,
    by_name,
    greenfield,
)
from natlab.scenario import (
    owner_switch_during_sync,
    policy_matrix,
    stale_reply_after_reuse,
)


class PolicyTests(unittest.TestCase):
    def test_names_include_control_plane_flavour(self):
        self.assertEqual(greenfield("quick").name, "quick-greenfield")
        self.assertEqual(brownfield("quick").name, "quick-brownfield")
        self.assertEqual(by_name("hold").name, "hold-greenfield")

    def test_quick_reuse_degrades_on_brownfield(self):
        quick = brownfield("quick")
        self.assertIsInstance(quick, GenerationQuickReuse)
        self.assertTrue(quick.degraded())
        self.assertFalse(quick.reuse_immediately())
        # It refuses to claim identifiers it cannot see.
        self.assertFalse(quick.checks_identifiers())

    def test_greenfield_quick_reuses_immediately(self):
        quick = greenfield("quick")
        self.assertFalse(quick.degraded())
        self.assertTrue(quick.reuse_immediately())

    def test_hold_always_reserves(self):
        for policy in (greenfield("hold"), brownfield("hold")):
            self.assertIsInstance(policy, HoldThenRelease)
            self.assertFalse(policy.reuse_immediately())
            self.assertGreater(policy.hold_ticks(), 0)

    def test_trusting_control_is_marked_unsafe(self):
        self.assertTrue(TrustingReuse().unsafe_demo)
        self.assertTrue(TrustingReuse().reuse_immediately())
        self.assertFalse(TrustingReuse().checks_identifiers())

    def test_unknown_policy_rejected(self):
        with self.assertRaises(ValueError):
            by_name("magic")


class ReuseScenarioTests(unittest.TestCase):
    def test_greenfield_quick_never_cross_talks(self):
        story = stale_reply_after_reuse(greenfield("quick"))
        self.assertTrue(story.reused_by_b)
        self.assertTrue(story.reused_by_c)
        self.assertEqual(story.cross_talk, 0)
        self.assertEqual(story.late_reply.status, "dropped")
        self.assertEqual(story.late_reply.reason, "stale-token")

    def test_greenfield_hold_routes_inside_reservation_and_drops_after(self):
        story = stale_reply_after_reuse(greenfield("hold"))
        self.assertFalse(story.reused_by_b)  # B gets the other port
        self.assertTrue(story.reused_by_c)  # C gets it after the hold expires
        self.assertEqual(story.cross_talk, 0)
        self.assertEqual(story.late_reply.status, "delivered")
        self.assertEqual(story.after_reservation_reply.reason, "stale-token")

    def test_unsafe_control_leaks_in_both_phases(self):
        story = stale_reply_after_reuse(TrustingReuse())
        self.assertEqual(story.cross_talk, 2)
        self.assertEqual(story.late_reply.status, "cross-talk")
        self.assertEqual(story.after_reservation_reply.status, "cross-talk")

    def test_brownfield_hold_cross_talks_after_the_hold_window(self):
        # The hold protects inside the window only; once the port is reused the
        # generation-less reply is indistinguishable from current traffic.
        story = stale_reply_after_reuse(brownfield("hold"))
        self.assertEqual(story.late_reply.status, "delivered")
        self.assertEqual(story.after_reservation_reply.status, "cross-talk")

    def test_brownfield_quick_degrades_to_hold(self):
        story = stale_reply_after_reuse(brownfield("quick"))
        self.assertFalse(story.reused_by_b)
        self.assertEqual(story.cross_talk, 1)

    def test_every_safe_greenfield_policy_is_leak_free(self):
        for policy in policy_matrix(wire_identifiers=True):
            if policy.name.startswith("trusting"):
                continue
            with self.subTest(policy=policy.name):
                self.assertEqual(stale_reply_after_reuse(policy).cross_talk, 0)


class SwitchScenarioTests(unittest.TestCase):
    def test_switch_before_replication_adopts_nothing(self):
        for policy in policy_matrix(wire_identifiers=True):
            with self.subTest(policy=policy.name):
                story = owner_switch_during_sync(policy)
                self.assertEqual(story.adopted, 0)
                self.assertEqual(story.dropped_local, 0)

    def test_hold_strands_the_parked_port(self):
        story = owner_switch_during_sync(greenfield("hold"))
        self.assertEqual(story.stranded_ports, [40000])

    def test_quick_releases_the_port_so_nothing_is_stranded(self):
        story = owner_switch_during_sync(greenfield("quick"))
        self.assertEqual(story.stranded_ports, [])

    def test_safe_policies_never_cross_talk_after_switch(self):
        for policy in policy_matrix(wire_identifiers=True):
            if policy.name.startswith("trusting"):
                continue
            with self.subTest(policy=policy.name):
                self.assertEqual(owner_switch_during_sync(policy).cross_talk, 0)

    def test_unsafe_control_cross_talks(self):
        self.assertEqual(owner_switch_during_sync(TrustingReuse()).cross_talk, 1)


if __name__ == "__main__":
    unittest.main()

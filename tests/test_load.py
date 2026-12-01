from __future__ import annotations

import unittest

from natlab.load import run_workload
from natlab.policies import brownfield, greenfield
from natlab.report import load_report, reuse_report, switch_report
from natlab.scenario import owner_switch_during_sync, stale_reply_after_reuse


class LoadTests(unittest.TestCase):
    def test_deterministic_for_a_seed(self):
        a = run_workload(greenfield("quick"), pool_size=2, ticks=80, seed=3)
        b = run_workload(greenfield("quick"), pool_size=2, ticks=80, seed=3)
        self.assertEqual(a.as_dict(), b.as_dict())

    def test_quick_beats_hold_on_a_tight_pool(self):
        hold = run_workload(greenfield("hold"), pool_size=2, ticks=160)
        quick = run_workload(greenfield("quick"), pool_size=2, ticks=160)
        self.assertGreater(quick.accept_rate, hold.accept_rate)
        self.assertLess(quick.percentile(quick.setup_wait, 0.5), hold.percentile(hold.setup_wait, 0.5))

    def test_brownfield_quick_matches_hold(self):
        hold = run_workload(brownfield("hold"), pool_size=2, ticks=120)
        quick = run_workload(brownfield("quick"), pool_size=2, ticks=120)
        self.assertEqual(hold.as_dict()["accept_rate"], quick.as_dict()["accept_rate"])
        self.assertEqual(hold.as_dict()["setup_wait"], quick.as_dict()["setup_wait"])

    def test_safe_policies_never_cross_talk_under_replay(self):
        for factory in (greenfield, brownfield):
            for kind in ("hold", "quick"):
                with self.subTest(policy=f"{kind}-{factory.__name__}"):
                    result = run_workload(
                        factory(kind),
                        pool_size=3,
                        ticks=120,
                        stale_fraction=0.5,
                        stale_after=30.0,
                    )
                    self.assertEqual(result.cross_talk, 0)

    def test_unsafe_control_cross_talks_under_replay(self):
        from natlab.policies import TrustingReuse

        result = run_workload(
            TrustingReuse(), pool_size=3, ticks=120, stale_fraction=0.5, stale_after=30.0
        )
        self.assertGreater(result.cross_talk, 0)

    def test_larger_pool_lifts_acceptance(self):
        tight = run_workload(greenfield("hold"), pool_size=2, ticks=200)
        loose = run_workload(greenfield("hold"), pool_size=8, ticks=200)
        self.assertGreater(loose.accept_rate, tight.accept_rate)


class ReportTests(unittest.TestCase):
    def test_reports_are_byte_stable(self):
        reuse = [stale_reply_after_reuse(greenfield("quick"))]
        switch = [owner_switch_during_sync(greenfield("quick"))]
        load = [run_workload(greenfield("quick"), pool_size=2, ticks=60)]
        first = "\n".join(
            [reuse_report(reuse), switch_report(switch), load_report(load)]
        )
        again = "\n".join(
            [
                reuse_report([stale_reply_after_reuse(greenfield("quick"))]),
                switch_report([owner_switch_during_sync(greenfield("quick"))]),
                load_report([run_workload(greenfield("quick"), pool_size=2, ticks=60)]),
            ]
        )
        self.assertEqual(first, again)

    def test_report_mentions_each_policy(self):
        reuse = [
            stale_reply_after_reuse(p)
            for p in (greenfield("hold"), greenfield("quick"))
        ]
        text = reuse_report(reuse)
        self.assertIn("hold-greenfield", text)
        self.assertIn("quick-greenfield", text)


if __name__ == "__main__":
    unittest.main()

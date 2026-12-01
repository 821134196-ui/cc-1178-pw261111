from __future__ import annotations

import json
import unittest

from natlab.replay import ScriptError, dump_default_script, replay, replay_file, validate_script

SCRIPT = {
    "pool": {"size": 2, "first_port": 40000},
    "sync": {"latency": 6.0},
    "policy": {"kind": "quick", "wire_identifiers": True},
    "steps": [
        {"at": 0, "op": "request", "id": "a", "flow": ["192.0.2.20", 5555, "203.0.113.90", 443]},
        {"at": 0, "op": "reply", "id": "a-late", "request": "a", "arrival": 30},
        {"at": 10, "op": "close", "flow": ["192.0.2.20", 5555, "203.0.113.90", 443]},
        {"at": 12, "op": "request", "id": "b", "flow": ["192.0.2.21", 5556, "203.0.113.91", 443]},
        {"at": 12, "op": "reply", "id": "b-reply", "request": "b", "delay": 12},
        {"at": 50, "op": "advance"},
    ],
}


class ReplayTests(unittest.TestCase):
    def test_safe_policy_drops_captured_stale_reply(self):
        result = replay(SCRIPT)
        rows = {row["reply"]: row for row in result.rows()}
        self.assertEqual(rows["a-late"]["status"], "dropped")
        self.assertEqual(rows["a-late"]["reason"], "stale-token")
        self.assertEqual(rows["b-reply"]["status"], "delivered")
        self.assertEqual(result.cross_talk, 0)

    def test_explicit_wire_values_change_the_verdict(self):
        script = json.loads(json.dumps(SCRIPT))
        # Freeze the stale packet's token to the current owner's token while
        # leaving its generation stale: the generation check alone catches it.
        script["steps"][1]["token"] = None
        result = replay(script)
        row = {r["reply"]: r for r in result.rows()}["a-late"]
        self.assertEqual(row["status"], "dropped")
        self.assertEqual(row["reason"], "stale-gen")

        # A fully forged packet that matches the live slot cannot be told
        # apart by any identifier check — that is the unsafe control's point.
        script = json.loads(json.dumps(SCRIPT))
        script["policy"] = {"kind": "trusting", "wire_identifiers": True}
        script["steps"][1]["gen"] = None
        script["steps"][1]["token"] = None
        result = replay(script)
        self.assertGreaterEqual(result.cross_talk, 1)

    def test_replay_without_identifiers_is_accepted_by_brownfield(self):
        script = json.loads(json.dumps(SCRIPT))
        script["policy"] = {"kind": "hold", "wire_identifiers": False}
        result = replay(script)
        row = {r["reply"]: r for r in result.rows()}["a-late"]
        self.assertEqual(row["status"], "delivered")
        self.assertEqual(row["reason"], "unchecked")

    def test_unsafe_policy_leaks_the_replayed_packet(self):
        script = json.loads(json.dumps(SCRIPT))
        script["policy"] = {"kind": "trusting", "wire_identifiers": True}
        result = replay(script)
        self.assertGreaterEqual(result.cross_talk, 1)

    def test_brownfield_degraded_policy_parses(self):
        script = json.loads(json.dumps(SCRIPT))
        script["policy"] = {"kind": "quick", "wire_identifiers": False}
        result = replay(script)
        self.assertTrue(result.policy.startswith("quick"))

    def test_flow_as_string_form(self):
        script = json.loads(json.dumps(SCRIPT))
        script["steps"][0]["flow"] = "192.0.2.20:5555->203.0.113.90:443"
        script["steps"][2]["flow"] = "192.0.2.20:5555->203.0.113.90:443"
        replay(script)  # must not raise

    def test_validation_rejects_backwards_time(self):
        bad = json.loads(json.dumps(SCRIPT))
        bad["steps"].append(
            {"at": 1, "op": "close", "flow": ["192.0.2.21", 5556, "203.0.113.91", 443]}
        )
        with self.assertRaises(ScriptError):
            validate_script(bad)

    def test_reply_steps_may_schedule_the_future_from_now(self):
        # A reply step issued at tick 0 with arrival 90 is normal.
        validate_script(SCRIPT)
        forward_reply_first = json.loads(json.dumps(SCRIPT))
        forward_reply_first["steps"].insert(
            1, {"at": 0, "op": "reply", "id": "early", "request": "a", "arrival": 90}
        )
        validate_script(forward_reply_first)

    def test_validation_rejects_unknown_op(self):
        bad = json.loads(json.dumps(SCRIPT))
        bad["steps"][1]["op"] = "teleport"
        with self.assertRaises(ScriptError):
            validate_script(bad)

    def test_shipped_example_round_trips(self):
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "example.json"
            dump_default_script(path)
            result = replay_file(path)
        self.assertEqual(result.cross_talk, 0)


if __name__ == "__main__":
    unittest.main()

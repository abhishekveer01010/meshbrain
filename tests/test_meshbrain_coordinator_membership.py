import unittest

from meshbrain_coordinator_membership import CoordinatorMembership, MembershipError


class CoordinatorMembershipTests(unittest.TestCase):
    def setUp(self):
        self.registry = CoordinatorMembership(
            heartbeat_timeout_seconds=15,
            heartbeat_interval_seconds=5,
            coordinator_epoch="epoch-test",
        )
        self.capabilities = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": ["ocr", "summarize"],
        }

    def register(self, session_id="session-a", now=100.0):
        return self.registry.register_node(
            node_id="android-ocr-01",
            base_url="http://192.0.2.10:5000",
            capabilities=self.capabilities,
            session_id=session_id,
            now_epoch=now,
            now_monotonic=1000.0,
        )

    def heartbeat(self, session_id, incarnation, capabilities=None, now=101.0):
        return self.registry.heartbeat(
            node_id="android-ocr-01",
            metrics={"metrics_sampled_at": now},
            session_id=session_id,
            incarnation=incarnation,
            capabilities=capabilities or self.capabilities,
            now_epoch=now,
            now_monotonic=1001.0,
        )

    def status(self, now_epoch=101.0, now_monotonic=1001.0):
        return self.registry.snapshot(
            now_epoch=now_epoch,
            now_monotonic=now_monotonic,
        )["nodes"][0]["status"]

    def test_registration_starts_in_joining_until_first_heartbeat(self):
        registered = self.register()
        self.assertTrue(registered["incarnation"].startswith("epoch-test:"))
        self.assertEqual(registered["incarnation_number"], 1)
        self.assertEqual(self.status(), "joining")

    def test_heartbeat_moves_node_online_then_suspect_then_offline(self):
        registered = self.register()
        self.heartbeat("session-a", registered["incarnation"])
        self.assertEqual(self.status(), "online")
        self.assertEqual(
            self.status(now_epoch=111.1, now_monotonic=1011.1),
            "suspect",
        )
        self.assertEqual(
            self.status(now_epoch=116.1, now_monotonic=1016.1),
            "offline",
        )

    def test_same_session_registration_is_idempotent(self):
        first = self.register("session-a")
        second = self.register("session-a", now=102.0)
        self.assertEqual(first["incarnation"], second["incarnation"])
        self.assertEqual(second["incarnation_number"], 1)

    def test_new_session_increments_incarnation_and_fences_old_session(self):
        first = self.register("session-a")
        second = self.register("session-b", now=102.0)
        self.assertNotEqual(first["incarnation"], second["incarnation"])
        self.assertEqual(second["incarnation_number"], 2)

        with self.assertRaises(MembershipError) as context:
            self.heartbeat("session-a", first["incarnation"])
        self.assertEqual(context.exception.status_code, 409)
        self.assertEqual(context.exception.error_code, "STALE_INCARNATION")

    def test_retired_session_cannot_re_register_and_take_over(self):
        self.register("session-a")
        self.register("session-b", now=102.0)
        with self.assertRaises(MembershipError) as context:
            self.register("session-a", now=103.0)
        self.assertEqual(context.exception.status_code, 409)

    def test_wrong_incarnation_is_rejected(self):
        registered = self.register("session-a")
        with self.assertRaises(MembershipError) as context:
            self.heartbeat("session-a", "wrong-incarnation")
        self.assertEqual(context.exception.status_code, 409)
        self.assertNotEqual(registered["incarnation"], "wrong-incarnation")

    def test_heartbeat_refreshes_live_capabilities(self):
        registered = self.register("session-a")
        current_capabilities = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": ["ocr"],
            "llm_available": False,
        }
        self.heartbeat(
            "session-a",
            registered["incarnation"],
            capabilities=current_capabilities,
        )
        node = self.registry.snapshot()["nodes"][0]
        self.assertEqual(node["tasks"], ["ocr"])
        self.assertFalse(node["capabilities"]["llm_available"])

    def test_capability_identity_mismatch_is_rejected(self):
        bad = dict(self.capabilities, node_id="different-node")
        with self.assertRaises(MembershipError) as context:
            self.registry.register_node(
                "android-ocr-01",
                "http://192.0.2.10:5000",
                bad,
                session_id="session-a",
            )
        self.assertEqual(context.exception.error_code, "WORKER_IDENTITY_MISMATCH")

    def test_new_coordinator_epoch_changes_fencing_token(self):
        first = self.register("session-a")
        new_coordinator = CoordinatorMembership(
            heartbeat_timeout_seconds=15,
            heartbeat_interval_seconds=5,
            coordinator_epoch="epoch-after-restart",
        )
        second = new_coordinator.register_node(
            "android-ocr-01",
            "http://192.0.2.10:5000",
            self.capabilities,
            session_id="session-a",
        )
        self.assertNotEqual(first["incarnation"], second["incarnation"])
        self.assertEqual(second["incarnation_number"], 1)

    def test_legacy_client_works_until_replaced_by_session_aware_client(self):
        legacy = self.registry.register_node(
            "android-ocr-01",
            "http://192.0.2.10:5000",
            self.capabilities,
            session_id=None,
        )
        self.registry.heartbeat(
            "android-ocr-01",
            metrics={"metrics_sampled_at": 101.0},
        )
        modern = self.register("session-modern", now=102.0)
        self.assertNotEqual(legacy["incarnation"], modern["incarnation"])

        with self.assertRaises(MembershipError) as context:
            self.registry.heartbeat(
                "android-ocr-01",
                metrics={},
            )
        self.assertEqual(context.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()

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
            "engines": {
                "ocr": {"runtime": "Tesseract"},
                "summarize": {"runtime": "llama.cpp"},
            },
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


    def m3_capabilities(self, tasks=None, ocr_available=True):
        if tasks is None:
            tasks = ["ocr"] if ocr_available else []
        return {
            "protocol_version": "1.0",
            "capability_contract_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": list(tasks),
            "engines": {
                "ocr": {
                    "runtime": "Tesseract",
                    "input_type": "image",
                    "output_type": "text",
                }
            },
            "manifest": {
                "schema_version": "1.0",
                "executors": {
                    "ocr": {
                        "executor_id": "meshbrain.ocr.tesseract",
                        "version": "1.0",
                        "transport": "multipart/form-data",
                        "input": {"type": "image"},
                        "output": {"type": "text"},
                        "runtime": {"name": "Tesseract", "version": None},
                    }
                },
                "models": {},
                "hardware": {"gpu": {"status": "unknown", "devices": []}},
            },
            "runtime_profile": {
                "schema_version": "1.0",
                "sampled_at": 100.0,
                "executors": {
                    "ocr": {
                        "available": bool(ocr_available),
                        "status": "ready" if ocr_available else "unavailable",
                        "sampled_at": 100.0,
                        "reason": None if ocr_available else "Tesseract unavailable",
                    }
                },
                "models": {},
                "resources": {},
                "network": {},
            },
        }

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
            "engines": {"ocr": {"runtime": "Tesseract"}},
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


    def test_m3_registration_accepts_and_retains_typed_contract(self):
        capabilities = self.m3_capabilities()
        registered = self.registry.register_node(
            "android-ocr-01",
            "http://192.0.2.10:5000",
            capabilities,
            session_id="session-m3",
            now_epoch=100.0,
            now_monotonic=1000.0,
        )
        self.assertEqual(registered["tasks"], ["ocr"])
        node = self.registry.snapshot()["nodes"][0]
        self.assertEqual(node["capabilities"]["capability_contract_version"], "1.0")
        self.assertIn("manifest", node["capabilities"])
        self.assertIn("runtime_profile", node["capabilities"])

    def test_m2_legacy_document_is_still_accepted(self):
        legacy = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": ["ocr"],
            "engines": {"ocr": {"runtime": "Tesseract"}},
        }
        registered = self.registry.register_node(
            "android-ocr-01",
            "http://192.0.2.10:5000",
            legacy,
            session_id="session-legacy",
        )
        self.assertEqual(registered["tasks"], ["ocr"])
        self.assertNotIn("manifest", self.registry.snapshot()["nodes"][0]["capabilities"])

    def test_partial_m3_registration_is_rejected_without_membership_mutation(self):
        invalid = self.m3_capabilities()
        del invalid["runtime_profile"]
        with self.assertRaises(MembershipError) as context:
            self.registry.register_node(
                "android-ocr-01",
                "http://192.0.2.10:5000",
                invalid,
                session_id="session-invalid",
            )
        self.assertEqual(context.exception.error_code, "INVALID_CAPABILITIES")
        self.assertEqual(self.registry.snapshot()["node_count"], 0)

    def test_malformed_m3_manifest_is_rejected(self):
        invalid = self.m3_capabilities()
        invalid["manifest"]["executors"]["ocr"]["transport"] = "grpc"
        with self.assertRaises(MembershipError) as context:
            self.registry.register_node(
                "android-ocr-01",
                "http://192.0.2.10:5000",
                invalid,
                session_id="session-invalid",
            )
        self.assertEqual(context.exception.error_code, "INVALID_CAPABILITIES")
        self.assertEqual(self.registry.snapshot()["node_count"], 0)

    def test_m3_heartbeat_updates_runtime_profile_and_available_tasks(self):
        initial = self.m3_capabilities()
        registered = self.registry.register_node(
            "android-ocr-01",
            "http://192.0.2.10:5000",
            initial,
            session_id="session-m3",
            now_epoch=100.0,
            now_monotonic=1000.0,
        )
        unavailable = self.m3_capabilities(tasks=[], ocr_available=False)
        self.registry.heartbeat(
            node_id="android-ocr-01",
            metrics={"metrics_sampled_at": 101.0},
            session_id="session-m3",
            incarnation=registered["incarnation"],
            capabilities=unavailable,
            now_epoch=101.0,
            now_monotonic=1001.0,
        )
        node = self.registry.snapshot()["nodes"][0]
        self.assertEqual(node["tasks"], [])
        self.assertIn("ocr", node["capabilities"]["manifest"]["executors"])
        self.assertFalse(
            node["capabilities"]["runtime_profile"]["executors"]["ocr"]["available"]
        )

    def test_invalid_m3_heartbeat_does_not_partially_update_node(self):
        initial = self.m3_capabilities()
        registered = self.registry.register_node(
            "android-ocr-01",
            "http://192.0.2.10:5000",
            initial,
            session_id="session-m3",
            now_epoch=100.0,
            now_monotonic=1000.0,
        )
        self.registry.heartbeat(
            node_id="android-ocr-01",
            metrics={"cpu_percent": 17, "metrics_sampled_at": 101.0},
            session_id="session-m3",
            incarnation=registered["incarnation"],
            capabilities=initial,
            now_epoch=101.0,
            now_monotonic=1001.0,
        )
        before = self.registry.snapshot(now_epoch=103.0, now_monotonic=1003.0)["nodes"][0]

        invalid = self.m3_capabilities()
        invalid["runtime_profile"]["executors"]["ocr"]["available"] = False
        with self.assertRaises(MembershipError):
            self.registry.heartbeat(
                node_id="android-ocr-01",
                metrics={"cpu_percent": 99, "metrics_sampled_at": 103.0},
                session_id="session-m3",
                incarnation=registered["incarnation"],
                capabilities=invalid,
                now_epoch=103.0,
                now_monotonic=1003.0,
            )

        after = self.registry.snapshot(now_epoch=103.0, now_monotonic=1003.0)["nodes"][0]
        self.assertEqual(after["capabilities"], before["capabilities"])
        self.assertEqual(after["metrics"], before["metrics"])
        self.assertEqual(after["last_seen_seconds_ago"], before["last_seen_seconds_ago"])

    def test_unavailable_capability_sentinel_withdraws_tasks_on_heartbeat(self):
        registered = self.register()
        sentinel = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": [],
            "capability_status": "unavailable",
        }
        self.registry.heartbeat(
            node_id="android-ocr-01",
            metrics={"metrics_sampled_at": 101.0},
            session_id="session-a",
            incarnation=registered["incarnation"],
            capabilities=sentinel,
            now_epoch=101.0,
            now_monotonic=1001.0,
        )
        node = self.registry.snapshot()["nodes"][0]
        self.assertEqual(node["tasks"], [])
        self.assertEqual(node["capabilities"]["capability_status"], "unavailable")

    def test_unavailable_capability_sentinel_is_not_accepted_at_registration(self):
        sentinel = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": [],
            "capability_status": "unavailable",
        }
        with self.assertRaises(MembershipError):
            self.registry.register_node(
                "android-ocr-01",
                "http://192.0.2.10:5000",
                sentinel,
                session_id="session-invalid",
            )
        self.assertEqual(self.registry.snapshot()["node_count"], 0)


    def test_partial_m3_marker_is_not_treated_as_unavailable_sentinel(self):
        registered = self.register()
        partial = {
            "protocol_version": "1.0",
            "node_id": "android-ocr-01",
            "tasks": [],
            "capability_status": "unavailable",
            "manifest": {},
        }
        with self.assertRaises(MembershipError) as context:
            self.registry.heartbeat(
                node_id="android-ocr-01",
                metrics={"metrics_sampled_at": 102.0},
                session_id="session-a",
                incarnation=registered["incarnation"],
                capabilities=partial,
                now_epoch=102.0,
                now_monotonic=1002.0,
            )
        self.assertEqual(context.exception.error_code, "INVALID_CAPABILITIES")
        node = self.registry.snapshot(now_epoch=102.0, now_monotonic=1002.0)["nodes"][0]
        self.assertEqual(node["tasks"], ["ocr", "summarize"])


if __name__ == "__main__":
    unittest.main()

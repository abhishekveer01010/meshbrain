import sys
import types
import unittest

try:
    import zeroconf
except ModuleNotFoundError:
    zeroconf = types.ModuleType("zeroconf")

    class _ServiceListener:
        pass

    zeroconf.Zeroconf = object
    zeroconf.ServiceBrowser = object
    zeroconf.ServiceListener = _ServiceListener
    sys.modules["zeroconf"] = zeroconf

from meshbrain_membership import StaleIncarnationError, WorkerMembership


class FakeResponse:
    def __init__(self, payload=None, status_code=200):
        self._payload = payload or {}
        self.status_code = status_code

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, responses=None):
        self.responses = list(responses or [])
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if not self.responses:
            raise AssertionError("No fake response queued")
        return self.responses.pop(0)

    def close(self):
        pass


class WorkerMembershipTests(unittest.TestCase):
    def setUp(self):
        self.config = {
            "worker": {"node_id": "node-test"},
            "cluster": {"api_token": "test-token"},
        }

    def make_membership(self, capabilities_provider=None):
        membership = WorkerMembership(
            config=self.config,
            metrics_provider=lambda: {"cpu": 10},
            heartbeat_interval=5,
            metrics_refresh_interval=5,
            capabilities_provider=capabilities_provider,
        )
        membership.session = FakeSession()
        return membership

    def test_session_id_is_created_once_per_worker_object(self):
        membership = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        self.assertIsInstance(membership.session_id, str)
        self.assertEqual(len(membership.session_id), 32)
        self.assertIsNone(membership.incarnation)

    def test_new_worker_process_gets_a_different_session_id(self):
        first = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        second = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        self.assertNotEqual(first.session_id, second.session_id)

    def test_registration_sends_session_id_and_stores_fencing_token(self):
        membership = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        membership.session.responses.append(FakeResponse({
            "status": "registered",
            "tasks": ["ocr"],
            "incarnation": "epoch:node-test:1",
            "incarnation_number": 1,
            "coordinator_epoch": "epoch",
        }))

        membership._register("http://coordinator", "http://worker:5000")

        payload = membership.session.calls[0][1]["json"]
        self.assertEqual(payload["session_id"], membership.session_id)
        self.assertEqual(membership.incarnation, "epoch:node-test:1")
        self.assertEqual(membership.incarnation_number, 1)
        self.assertEqual(membership.coordinator_epoch, "epoch")

    def test_session_heartbeat_includes_identity_metrics_and_capabilities(self):
        provider_calls = []

        def capabilities_provider():
            provider_calls.append(True)
            return {"protocol_version": "1.0", "node_id": "node-test", "tasks": ["ocr"]}

        membership = self.make_membership(capabilities_provider)
        membership.incarnation = "epoch:node-test:4"
        membership.session.responses.append(FakeResponse({"status": "heartbeat_received"}))

        result = membership._send_heartbeat("http://coordinator", "http://worker:5000")

        payload = membership.session.calls[0][1]["json"]
        self.assertEqual(result, "acknowledged")
        self.assertEqual(payload["session_id"], membership.session_id)
        self.assertEqual(payload["incarnation"], "epoch:node-test:4")
        self.assertEqual(payload["metrics"], {})
        self.assertEqual(payload["capabilities"]["tasks"], ["ocr"])
        self.assertEqual(len(provider_calls), 1)

    def test_capabilities_provider_is_called_for_every_heartbeat(self):
        count = {"value": 0}

        def provider():
            count["value"] += 1
            return {
                "protocol_version": "1.0",
                "node_id": "node-test",
                "tasks": ["ocr"] if count["value"] == 1 else [],
            }

        membership = self.make_membership(provider)
        membership.incarnation = "epoch:node-test:1"
        membership.session.responses.extend([
            FakeResponse({"status": "heartbeat_received"}),
            FakeResponse({"status": "heartbeat_received"}),
        ])

        membership._send_heartbeat("http://coordinator", "http://worker:5000")
        membership._send_heartbeat("http://coordinator", "http://worker:5000")

        first = membership.session.calls[0][1]["json"]["capabilities"]
        second = membership.session.calls[1][1]["json"]["capabilities"]
        self.assertEqual(first["tasks"], ["ocr"])
        self.assertEqual(second["tasks"], [])
        self.assertEqual(count["value"], 2)

    def test_bad_capability_provider_fails_closed_by_withdrawing_tasks(self):
        membership = self.make_membership(lambda: {"node_id": "wrong", "tasks": ["ocr"]})
        membership.incarnation = "epoch:node-test:1"
        membership.session.responses.append(FakeResponse({"status": "heartbeat_received"}))

        membership._send_heartbeat("http://coordinator", "http://worker:5000")

        payload = membership.session.calls[0][1]["json"]
        self.assertEqual(payload["capabilities"]["tasks"], [])
        self.assertEqual(payload["capabilities"]["capability_status"], "unavailable")

    def test_404_reregisters_same_process_session(self):
        membership = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        membership.incarnation = "old-epoch:node-test:1"
        session_id = membership.session_id
        membership.session.responses.extend([
            FakeResponse({"error": "Node not registered"}, status_code=404),
            FakeResponse({
                "status": "registered",
                "tasks": ["ocr"],
                "incarnation": "new-epoch:node-test:1",
                "incarnation_number": 1,
                "coordinator_epoch": "new-epoch",
            }),
        ])

        result = membership._send_heartbeat("http://coordinator", "http://worker:5000")

        self.assertEqual(result, "re_registered")
        self.assertEqual(membership.session.calls[0][1]["json"]["session_id"], session_id)
        self.assertEqual(membership.session.calls[1][1]["json"]["session_id"], session_id)
        self.assertEqual(membership.incarnation, "new-epoch:node-test:1")

    def test_stale_session_409_raises_terminal_error(self):
        membership = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        membership.incarnation = "epoch:node-test:1"
        membership.session.responses.append(FakeResponse({
            "code": "STALE_INCARNATION",
            "error": "superseded",
        }, status_code=409))

        with self.assertRaises(StaleIncarnationError):
            membership._send_heartbeat("http://coordinator", "http://worker:5000")

    def test_run_stops_heartbeat_loop_after_stale_incarnation(self):
        membership = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        membership.incarnation = "epoch:node-test:1"
        membership.session.responses.append(FakeResponse({
            "code": "STALE_INCARNATION",
            "error": "superseded",
        }, status_code=409))

        def fake_discover_and_register():
            membership.coordinator_url = "http://coordinator"
            membership.worker_base_url = "http://worker:5000"

        membership._discover_and_register = fake_discover_and_register
        membership._run()

        self.assertTrue(membership.stale_event.is_set())
        self.assertTrue(membership.stop_event.is_set())
        self.assertEqual(len(membership.session.calls), 1)

    def test_legacy_mode_preserves_old_registration_and_heartbeat_shape(self):
        membership = self.make_membership()
        membership.session.responses.extend([
            FakeResponse({"status": "registered", "tasks": ["ocr"]}),
            FakeResponse({"status": "heartbeat_received"}),
        ])

        membership._register("http://coordinator", "http://worker:5000")
        membership._send_heartbeat("http://coordinator", "http://worker:5000")

        register_payload = membership.session.calls[0][1]["json"]
        heartbeat_payload = membership.session.calls[1][1]["json"]
        self.assertNotIn("session_id", register_payload)
        self.assertNotIn("session_id", heartbeat_payload)
        self.assertNotIn("capabilities", heartbeat_payload)

    def test_process_session_id_does_not_change_after_404_reregistration(self):
        membership = self.make_membership(lambda: {
            "node_id": "node-test", "tasks": ["ocr"]
        })
        original_session_id = membership.session_id
        membership.incarnation = "old-epoch:node-test:1"
        membership.session.responses.extend([
            FakeResponse({"error": "missing"}, status_code=404),
            FakeResponse({
                "status": "registered",
                "tasks": ["ocr"],
                "incarnation": "epoch:node-test:2",
                "incarnation_number": 2,
                "coordinator_epoch": "epoch",
            }),
        ])

        membership._send_heartbeat("http://coordinator", "http://worker:5000")
        self.assertEqual(membership.session_id, original_session_id)


if __name__ == "__main__":
    unittest.main()

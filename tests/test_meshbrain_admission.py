import tempfile
import threading
import time
import unittest
from pathlib import Path

from meshbrain_admission import AdmissionRejected, SQLiteAdmissionController


class AdmissionControllerTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "admission-test.db"
        self.controller = SQLiteAdmissionController(
            self.db_path,
            queue_capacity=8,
            aging_interval_seconds=0.1,
            poll_interval_seconds=0.01,
            default_queue_timeout_seconds=3,
            reservation_ttl_seconds=2,
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_reserve_release_and_release_is_idempotent(self):
        reservation = self.controller.acquire("worker-a", 1)
        self.assertEqual(self.controller.snapshot()["active_reservations"]["worker-a"], 1)
        self.assertTrue(reservation.release())
        self.assertFalse(reservation.release())
        self.assertEqual(self.controller.snapshot()["active_reservations"], {})

    def test_wrong_token_cannot_release_reservation(self):
        reservation = self.controller.acquire("worker-a", 1)
        self.assertFalse(self.controller.release(reservation.request_id, "wrong-token"))
        self.assertTrue(reservation.release())

    def test_bounded_queue_returns_429_when_full(self):
        controller = SQLiteAdmissionController(
            self.db_path,
            queue_capacity=1,
            poll_interval_seconds=0.01,
            default_queue_timeout_seconds=3,
        )
        blocker = controller.acquire("worker-a", 1)
        acquired = threading.Event()
        release_waiter = threading.Event()
        waiter_errors = []

        def queued_worker():
            try:
                reservation = controller.acquire(
                    "worker-a", 1, request_id="queued-request", deadline_at=time.time() + 2
                )
                acquired.set()
                release_waiter.wait(2)
                reservation.release()
            except Exception as error:
                waiter_errors.append(error)

        thread = threading.Thread(target=queued_worker)
        thread.start()
        deadline = time.time() + 1
        while controller.snapshot()["waiting_count"] != 1 and time.time() < deadline:
            time.sleep(0.01)
        self.assertEqual(controller.snapshot()["waiting_count"], 1)

        with self.assertRaises(AdmissionRejected) as caught:
            controller.acquire("worker-a", 1, request_id="overflow", deadline_at=time.time() + 1)
        self.assertEqual(caught.exception.error_code, "ADMISSION_QUEUE_FULL")
        self.assertEqual(caught.exception.status_code, 429)

        blocker.release()
        self.assertTrue(acquired.wait(1))
        release_waiter.set()
        thread.join(2)
        self.assertFalse(thread.is_alive())
        self.assertEqual(waiter_errors, [])

    def test_manifest_limit_is_never_exceeded_under_concurrent_submissions(self):
        worker_count = 8
        barrier = threading.Barrier(worker_count)
        controllers = [
            SQLiteAdmissionController(
                self.db_path,
                queue_capacity=8,
                aging_interval_seconds=0.1,
                poll_interval_seconds=0.01,
                default_queue_timeout_seconds=5,
                reservation_ttl_seconds=2,
            )
            for _ in range(worker_count)
        ]
        lock = threading.Lock()
        active = 0
        maximum_active = 0
        successes = []
        errors = []

        def submit(index):
            nonlocal active, maximum_active
            try:
                barrier.wait(2)
                reservation = controllers[index].acquire(
                    "worker-shared",
                    2,
                    request_id=f"parallel-{index}",
                    deadline_at=time.time() + 5,
                )
                with lock:
                    active += 1
                    maximum_active = max(maximum_active, active)
                time.sleep(0.04)
                with lock:
                    active -= 1
                    successes.append(index)
                reservation.release()
            except Exception as error:
                errors.append(error)

        threads = [threading.Thread(target=submit, args=(i,)) for i in range(worker_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(8)

        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(len(successes), worker_count)
        self.assertLessEqual(maximum_active, 2)

    def test_waiting_request_expires_at_deadline(self):
        blocker = self.controller.acquire("worker-a", 1)
        result = {}

        def wait_for_slot():
            try:
                self.controller.acquire(
                    "worker-a", 1, request_id="deadline-request", deadline_at=time.time() + 0.15
                )
            except Exception as error:
                result["error"] = error

        thread = threading.Thread(target=wait_for_slot)
        thread.start()
        thread.join(2)
        blocker.release()
        self.assertFalse(thread.is_alive())
        self.assertIsInstance(result.get("error"), AdmissionRejected)
        self.assertEqual(result["error"].error_code, "ADMISSION_DEADLINE_EXCEEDED")
        self.assertEqual(result["error"].status_code, 408)

    def test_expired_reservation_slot_is_reclaimed(self):
        short_ttl_controller = SQLiteAdmissionController(
            self.db_path,
            queue_capacity=4,
            poll_interval_seconds=0.01,
            reservation_ttl_seconds=0.05,
        )
        first = short_ttl_controller.acquire("worker-a", 1)
        time.sleep(0.08)
        second = short_ttl_controller.acquire("worker-a", 1, deadline_at=time.time() + 1)
        self.assertEqual(
            short_ttl_controller.get_request(first.request_id)["state"], "EXPIRED"
        )
        self.assertEqual(
            short_ttl_controller.snapshot()["active_reservations"]["worker-a"], 1
        )
        second.release()

    def test_aging_bonus_can_move_an_older_request_ahead_of_new_arrivals(self):
        old_effective = self.controller._effective_priority(
            priority=0, enqueued_at=100.0, now=110.0, aging_interval_seconds=1.0
        )
        new_effective = self.controller._effective_priority(
            priority=8, enqueued_at=109.0, now=110.0, aging_interval_seconds=1.0
        )
        self.assertGreater(old_effective, new_effective)

    def test_reservation_can_be_renewed(self):
        reservation = self.controller.acquire("worker-a", 1)
        old_expiry = reservation.expires_at
        self.assertTrue(reservation.renew(ttl_seconds=5))
        self.assertGreater(reservation.expires_at, old_expiry)
        reservation.release()

    def test_queue_can_admit_immediate_work_when_waiting_capacity_is_zero(self):
        controller = SQLiteAdmissionController(
            self.db_path,
            queue_capacity=0,
            poll_interval_seconds=0.01,
            default_queue_timeout_seconds=0.2,
        )
        reservation = controller.acquire("worker-free", 1)
        self.assertEqual(controller.snapshot()["waiting_count"], 0)
        reservation.release()
        blocker = controller.acquire("worker-busy", 1)
        with self.assertRaises(AdmissionRejected) as caught:
            controller.acquire("worker-busy", 1)
        self.assertEqual(caught.exception.error_code, "ADMISSION_QUEUE_FULL")
        blocker.release()


if __name__ == "__main__":
    unittest.main(verbosity=2)

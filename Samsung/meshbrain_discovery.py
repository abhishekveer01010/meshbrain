
import ipaddress
import threading
import time

import requests

from zeroconf import Zeroconf, ServiceBrowser, ServiceListener


SERVICE_TYPE = "_meshbrain._tcp.local."
EXPECTED_PROTOCOL = "1.0"


class CoordinatorListener(ServiceListener):

    def __init__(self):
        self.lock = threading.Lock()
        self.candidates = []

    def add_service(self, zeroconf, service_type, name):
        self.capture_service(zeroconf, service_type, name)

    def update_service(self, zeroconf, service_type, name):
        self.capture_service(zeroconf, service_type, name)

    def remove_service(self, zeroconf, service_type, name):
        pass

    def capture_service(self, zeroconf, service_type, name):
        info = zeroconf.get_service_info(
            service_type,
            name,
            timeout=3000
        )

        if info is None:
            return

        properties = info.properties or {}

        role = properties.get(b"role", b"").decode(
            "utf-8", errors="ignore"
        )

        protocol = properties.get(b"protocol", b"").decode(
            "utf-8", errors="ignore"
        )

        path = properties.get(b"path", b"/health").decode(
            "utf-8", errors="ignore"
        )

        if role != "coordinator":
            return

        if protocol != EXPECTED_PROTOCOL:
            return

        if not path.startswith("/"):
            return

        addresses = info.parsed_addresses()

        candidates = []

        for address in addresses:
            try:
                parsed_address = ipaddress.ip_address(address)
            except ValueError:
                continue

            if parsed_address.version != 4:
                continue

            if parsed_address.is_loopback or parsed_address.is_unspecified:
                continue

            candidates.append({
                "address": address,
                "port": info.port,
                "health_path": path,
                "service_name": name
            })

        with self.lock:
            for candidate in candidates:
                if candidate not in self.candidates:
                    self.candidates.append(candidate)

    def get_candidates(self):
        with self.lock:
            candidates = list(self.candidates)
            self.candidates.clear()

        return candidates


def verify_coordinator(candidate):
    address = candidate["address"]
    port = candidate["port"]
    health_path = candidate["health_path"]

    base_url = f"http://{address}:{port}"
    health_url = base_url + health_path

    try:
        response = requests.get(
            health_url,
            timeout=3
        )

        response.raise_for_status()

        health = response.json()

        if not isinstance(health, dict):
            return None

        if health.get("coordinator") != "meshbrain":
            return None

        if health.get("status") != "online":
            return None

        if health.get("protocol_version") != EXPECTED_PROTOCOL:
            return None

        return base_url

    except (
        requests.RequestException,
        ValueError
    ):
        return None


def discover_coordinator(timeout=15):
    if timeout <= 0:
        raise ValueError("Discovery timeout must be positive.")

    zeroconf = Zeroconf()
    listener = CoordinatorListener()

    browser = None

    try:
        browser = ServiceBrowser(
            zeroconf,
            SERVICE_TYPE,
            listener
        )

        print("[MeshBrain Discovery] Searching for coordinator...")

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            candidates = listener.get_candidates()

            for candidate in candidates:
                coordinator_url = verify_coordinator(candidate)

                if coordinator_url:
                    print(
                        "[MeshBrain Discovery] Coordinator found:",
                        coordinator_url
                    )

                    return coordinator_url

            time.sleep(0.2)

        raise TimeoutError(
            f"No reachable MeshBrain coordinator found "
            f"within {timeout} seconds."
        )

    finally:
        if browser is not None:
            browser.cancel()

        zeroconf.close()



def resolve_coordinator_url(config, timeout=15):
    try:
        return discover_coordinator(timeout=timeout)

    except Exception as discovery_error:
        fallback_url = (
            config.get("cluster", {}).get("coordinator_url")
        )

        if (
            not isinstance(fallback_url, str)
            or not fallback_url.strip()
            or fallback_url.lower() == "auto"
        ):
            raise RuntimeError(
                "mDNS discovery failed and no configured "
                "coordinator fallback is available."
            ) from discovery_error

        fallback_url = fallback_url.rstrip("/")

        print(
            "[MeshBrain Discovery] mDNS discovery failed. "
            "Trying configured fallback."
        )

        try:
            response = requests.get(
                f"{fallback_url}/health",
                timeout=5
            )

            response.raise_for_status()
            health = response.json()

            if (
                health.get("coordinator") != "meshbrain"
                or health.get("status") != "online"
                or health.get("protocol_version") != "1.0"
            ):
                raise RuntimeError(
                    "Fallback endpoint is not a compatible "
                    "MeshBrain coordinator."
                )

            print(
                "[MeshBrain Discovery] Configured coordinator "
                "fallback verified:",
                fallback_url
            )

            return fallback_url

        except (requests.RequestException, ValueError) as error:
            raise RuntimeError(
                "Both mDNS discovery and configured coordinator "
                "fallback failed."
            ) from error

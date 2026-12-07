
import json
import socket

from pathlib import Path
from urllib.parse import urlparse


CONFIG_PATH = Path(__file__).resolve().with_name(
    "meshbrain_config.json"
)


def load_config():
    if not CONFIG_PATH.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {CONFIG_PATH}"
        )

    try:
        config = json.loads(
            CONFIG_PATH.read_text(encoding="utf-8")
        )
    except json.JSONDecodeError as error:
        raise ValueError(
            f"Invalid JSON configuration: {error}"
        ) from error

    if not isinstance(config, dict):
        raise ValueError("Configuration must be a JSON object.")

    cluster = config.get("cluster")
    worker = config.get("worker")

    if not isinstance(cluster, dict) or not isinstance(worker, dict):
        raise ValueError("Missing cluster or worker configuration.")

    coordinator_url = cluster.get("coordinator_url")
    api_token = cluster.get("api_token")

    if not isinstance(coordinator_url, str) or not coordinator_url.strip():
        raise ValueError("coordinator_url must be a non-empty string.")

    if coordinator_url.lower() != "auto":
        parsed = urlparse(coordinator_url)

        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("Invalid coordinator URL.")

    if not isinstance(api_token, str) or not api_token:
        raise ValueError("A valid API token is required.")

    token_marker = api_token.strip().upper()
    if token_marker in {
        "YOUR_TOKEN",
        "REPLACE_ME",
        "CHANGE_ME",
        "PASTE_SHARED_COORDINATOR_TOKEN_HERE",
    } or token_marker.startswith(("PASTE_", "YOUR_")):
        raise ValueError("Replace the placeholder API token.")

    if not worker.get("node_id"):
        raise ValueError("Worker node_id is required.")

    port = worker.get("port")

    if (
        not isinstance(port, int)
        or isinstance(port, bool)
        or not 1 <= port <= 65535
    ):
        raise ValueError("Worker port must be between 1 and 65535.")

    return config


def resolve_advertise_host(config, coordinator_url=None):
    worker = config["worker"]
    configured_host = worker.get("advertise_host", "auto")

    if configured_host != "auto":
        return configured_host

    target_url = (
        coordinator_url
        or config["cluster"]["coordinator_url"]
    )

    if target_url.lower() == "auto":
        raise RuntimeError(
            "A discovered coordinator URL is required "
            "to determine the worker network interface."
        )

    parsed = urlparse(target_url)

    coordinator_host = parsed.hostname
    coordinator_port = parsed.port

    if coordinator_port is None:
        coordinator_port = (
            443 if parsed.scheme == "https" else 80
        )

    if coordinator_host in ("localhost", "127.0.0.1", "::1"):
        raise RuntimeError(
            "Coordinator must use a LAN-reachable address."
        )

    sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    try:
        sock.connect(
            (coordinator_host, coordinator_port)
        )

        local_ip = sock.getsockname()[0]

    except OSError as error:
        raise RuntimeError(
            f"Could not determine the network interface: {error}"
        ) from error

    finally:
        sock.close()

    if local_ip.startswith("127.") or local_ip == "0.0.0.0":
        raise RuntimeError("Detected an unusable worker address.")

    return local_ip


def get_worker_base_url(config, coordinator_url=None):
    host = resolve_advertise_host(
        config,
        coordinator_url=coordinator_url
    )

    port = config["worker"]["port"]

    return f"http://{host}:{port}"

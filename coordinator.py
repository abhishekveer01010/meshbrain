import ipaddress
import psutil
import time
import threading
import socket

import requests

from urllib.parse import urlparse
from flask import Flask, request, jsonify

from zeroconf import ServiceInfo, Zeroconf

from meshbrain_config import load_config


app = Flask(__name__)

CONFIG = load_config()

API_TOKEN = CONFIG["cluster"]["api_token"]

HEARTBEAT_TIMEOUT = (
    CONFIG["coordinator"]["heartbeat_timeout_seconds"]
)

HOST = CONFIG["coordinator"]["host"]
PORT = CONFIG["coordinator"]["port"]

SERVICE_TYPE = "_meshbrain._tcp.local."
SERVICE_NAME = (
    "MeshBrain Coordinator._meshbrain._tcp.local."
)

nodes = {}
registry_lock = threading.RLock()


def is_authorized():
    return request.headers.get("X-MeshBrain-Token") == API_TOKEN




def get_coordinator_advertise_addresses():
    sock = socket.socket(
        socket.AF_INET,
        socket.SOCK_DGRAM
    )

    try:
        sock.connect(("1.1.1.1", 53))
        selected_ip = sock.getsockname()[0]

    except OSError as error:
        raise RuntimeError(
            f"Could not determine the default network interface: {error}"
        ) from error

    finally:
        sock.close()

    try:
        parsed_ip = ipaddress.ip_address(selected_ip)
    except ValueError as error:
        raise RuntimeError(
            f"Invalid selected interface address: {selected_ip}"
        ) from error

    if (
        parsed_ip.is_loopback
        or parsed_ip.is_link_local
        or parsed_ip.is_unspecified
        or parsed_ip.is_multicast
    ):
        raise RuntimeError(
            f"Unusable coordinator advertisement address: {selected_ip}"
        )

    interface_found = False

    interface_addresses = psutil.net_if_addrs()
    interface_stats = psutil.net_if_stats()

    for interface_name, address_list in interface_addresses.items():
        stats = interface_stats.get(interface_name)

        if stats is None or not stats.isup:
            continue

        for address in address_list:
            if (
                address.family == socket.AF_INET
                and address.address == selected_ip
            ):
                interface_found = True
                break

        if interface_found:
            break

    if not interface_found:
        raise RuntimeError(
            f"Selected address {selected_ip} does not belong "
            "to an active network interface."
        )

    print(
        "[MeshBrain] Selected coordinator network interface:",
        selected_ip
    )

    return [selected_ip]



def start_mdns_advertisement():
    advertise_addresses = get_coordinator_advertise_addresses()

    service_info = ServiceInfo(
        SERVICE_TYPE,
        SERVICE_NAME,
        addresses=[
    socket.inet_aton(address)
    for address in advertise_addresses
],
        port=PORT,
        properties={
            "role": "coordinator",
            "protocol": "1.0",
            "path": "/health"
        },
        server="meshbrain-coordinator.local."
    )

    zeroconf = Zeroconf(
    interfaces=advertise_addresses
)

    try:
        zeroconf.register_service(service_info)

    except Exception:
        zeroconf.close()
        raise

    print("\n[MeshBrain] mDNS advertisement active.")
    print("[MeshBrain] Service:", SERVICE_TYPE)
    print("[MeshBrain] Advertised IPv4 addresses:")

    for address in advertise_addresses:
        print("  -", address)

    print("[MeshBrain] Port:", PORT)

    return zeroconf, service_info



@app.get("/health")
def health():
    return jsonify({
        "coordinator": "meshbrain",
        "status": "online",
        "protocol_version": "1.0"
    })


@app.post("/register")
def register_node():
    if not is_authorized():
        return jsonify({
            "error": "Unauthorized"
        }), 401

    data = request.get_json(silent=True) or {}

    node_id = data.get("node_id")
    base_url = data.get("base_url")

    if not isinstance(node_id, str) or not node_id.strip():
        return jsonify({
            "error": "Valid node_id is required"
        }), 400

    if not isinstance(base_url, str):
        return jsonify({
            "error": "Valid base_url is required"
        }), 400

    base_url = base_url.rstrip("/")

    parsed = urlparse(base_url)

    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or parsed.hostname in (
            "localhost",
            "127.0.0.1",
            "0.0.0.0"
        )
    ):
        return jsonify({
            "error": "Invalid worker address"
        }), 400

    try:
        response = requests.get(
            f"{base_url}/capabilities",
            timeout=5
        )

        response.raise_for_status()
        capabilities = response.json()

    except (requests.RequestException, ValueError) as error:
        return jsonify({
            "error": "Worker capability discovery failed",
            "details": str(error)
        }), 503

    if not isinstance(capabilities, dict):
        return jsonify({
            "error": "Invalid capabilities response"
        }), 400

    if capabilities.get("node_id") != node_id:
        return jsonify({
            "error": "Worker identity mismatch"
        }), 400

    tasks = capabilities.get("tasks", [])

    if (
        not isinstance(tasks, list)
        or not all(isinstance(task, str) for task in tasks)
    ):
        return jsonify({
            "error": "Invalid worker task capabilities"
        }), 400

    current_time = time.time()

    with registry_lock:
        previous = nodes.get(node_id, {})

        nodes[node_id] = {
            "node_id": node_id,
            "base_url": base_url,
            "tasks": tasks,
            "capabilities": capabilities,
            "first_seen": previous.get(
                "first_seen",
                current_time
            ),
            "last_seen": current_time,
            "metrics": previous.get("metrics", {})
        }

    return jsonify({
        "status": "registered",
        "node_id": node_id,
        "tasks": tasks
    })


@app.post("/heartbeat")
def heartbeat():
    if not is_authorized():
        return jsonify({
            "error": "Unauthorized"
        }), 401

    data = request.get_json(silent=True) or {}

    node_id = data.get("node_id")
    metrics = data.get("metrics", {})

    if not isinstance(node_id, str) or not node_id:
        return jsonify({
            "error": "Valid node_id is required"
        }), 400

    if not isinstance(metrics, dict):
        return jsonify({
            "error": "metrics must be an object"
        }), 400

    with registry_lock:
        if node_id not in nodes:
            return jsonify({
                "error": "Node not registered"
            }), 404

        node = nodes[node_id]
        node["last_seen"] = time.time()

        if metrics:
            node["metrics"] = metrics

    return jsonify({
        "status": "heartbeat_received",
        "node_id": node_id
    })


@app.get("/nodes")
def list_nodes():
    current_time = time.time()

    with registry_lock:
        snapshot = [
            dict(node)
            for node in nodes.values()
        ]

    result = []

    for node in snapshot:
        heartbeat_age = (
            current_time - node["last_seen"]
        )

        metrics = node.get("metrics", {})

        sampled_at = metrics.get("metrics_sampled_at")

        metrics_age = None

        if isinstance(sampled_at, (int, float)):
            metrics_age = round(
                max(0, current_time - sampled_at),
                2
            )

        result.append({
            "node_id": node["node_id"],
            "base_url": node["base_url"],
            "tasks": node["tasks"],
            "capabilities": node["capabilities"],
            "status": (
                "online"
                if heartbeat_age <= HEARTBEAT_TIMEOUT
                else "offline"
            ),
            "last_seen_seconds_ago": round(
                heartbeat_age,
                2
            ),
            "metrics_age_seconds": metrics_age,
            "metrics": metrics
        })

    return jsonify({
        "node_count": len(result),
        "nodes": result
    })


if __name__ == "__main__":
    zeroconf = None
    service_info = None

    try:
        zeroconf, service_info = start_mdns_advertisement()

        print("\n[MeshBrain] Coordinator starting...")
        print(f"[MeshBrain] HTTP endpoint: http://{HOST}:{PORT}")

        app.run(
            host=HOST,
            port=PORT,
            debug=False,
            threaded=True
        )

    finally:
        if zeroconf is not None:
            print("\n[MeshBrain] Stopping mDNS advertisement.")

            if service_info is not None:
                zeroconf.unregister_service(service_info)

            zeroconf.close()

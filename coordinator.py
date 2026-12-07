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
from meshbrain_coordinator_membership import (
    CoordinatorMembership,
    MembershipError,
)
from meshbrain_dashboard import register_dashboard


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

HEARTBEAT_INTERVAL_SECONDS = 5.0
membership_registry = CoordinatorMembership(
    heartbeat_timeout_seconds=HEARTBEAT_TIMEOUT,
    heartbeat_interval_seconds=HEARTBEAT_INTERVAL_SECONDS,
)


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
        "protocol_version": "1.0",
        "coordinator_epoch": membership_registry.coordinator_epoch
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
    session_id = data.get("session_id")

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

    try:
        registered = membership_registry.register_node(
            node_id=node_id,
            base_url=base_url,
            capabilities=capabilities,
            session_id=session_id,
        )

    except MembershipError as error:
        return jsonify({
            "error": str(error),
            "code": error.error_code,
        }), error.status_code

    return jsonify({
        "status": "registered",
        "node_id": registered["node_id"],
        "tasks": registered["tasks"],
        "incarnation": registered["incarnation"],
        "incarnation_number": registered["incarnation_number"],
        "coordinator_epoch": registered["coordinator_epoch"],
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
    session_id = data.get("session_id")
    incarnation = data.get("incarnation")
    capabilities = data.get("capabilities")

    if not isinstance(node_id, str) or not node_id:
        return jsonify({
            "error": "Valid node_id is required"
        }), 400

    if not isinstance(metrics, dict):
        return jsonify({
            "error": "metrics must be an object"
        }), 400

    try:
        result = membership_registry.heartbeat(
            node_id=node_id,
            metrics=metrics,
            session_id=session_id,
            incarnation=incarnation,
            capabilities=capabilities,
        )

    except MembershipError as error:
        return jsonify({
            "error": str(error),
            "code": error.error_code,
        }), error.status_code

    return jsonify(result)


@app.get("/nodes")
def list_nodes():
    return jsonify(membership_registry.snapshot())

register_dashboard(
    app,
    nodes_snapshot=membership_registry.snapshot,
    coordinator_file=__file__,
)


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

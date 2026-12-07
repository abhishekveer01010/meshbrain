
import socket
import time

from zeroconf import ServiceInfo, Zeroconf

from meshbrain_config import load_config, resolve_advertise_host


CONFIG = load_config()

HOST = resolve_advertise_host(CONFIG)
PORT = CONFIG["coordinator"]["port"]

SERVICE_TYPE = "_meshbrain._tcp.local."
SERVICE_NAME = "MeshBrain Coordinator._meshbrain._tcp.local."


def main():
    info = ServiceInfo(
        SERVICE_TYPE,
        SERVICE_NAME,
        addresses=[socket.inet_aton(HOST)],
        port=PORT,
        properties={
            "role": "coordinator",
            "protocol": "1.0",
            "path": "/health"
        },
        server="meshbrain-coordinator.local."
    )

    zeroconf = Zeroconf(interfaces=[HOST])

    try:
        zeroconf.register_service(info)

        print("MeshBrain coordinator advertised successfully.")
        print("Service:", SERVICE_TYPE)
        print("Address:", HOST)
        print("Port:", PORT)
        print("Waiting for discovery requests. Press CTRL+C to stop.")

        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\nStopping mDNS advertisement.")

    finally:
        zeroconf.unregister_service(info)
        zeroconf.close()


if __name__ == "__main__":
    main()

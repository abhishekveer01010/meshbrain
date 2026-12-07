
from meshbrain_config import (
    load_config,
    get_worker_base_url
)

from meshbrain_discovery import resolve_coordinator_url


def main():
    config = load_config()

    coordinator_url = resolve_coordinator_url(
        config,
        timeout=15
    )

    worker_url = get_worker_base_url(
        config,
        coordinator_url=coordinator_url
    )

    print("\n========== WORKER DISCOVERY RESULT ==========")
    print("Coordinator:", coordinator_url)
    print("Node ID:", config["worker"]["node_id"])
    print("Worker address:", worker_url)
    print("Discovery and network configuration: PASSED")


if __name__ == "__main__":
    main()

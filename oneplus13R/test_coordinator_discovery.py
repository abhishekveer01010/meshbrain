
from meshbrain_discovery import discover_coordinator


def main():
    print("\n========== MESHBRAIN DISCOVERY TEST ==========")

    coordinator_url = discover_coordinator(timeout=15)

    print("\nDiscovery successful.")
    print("Discovered coordinator:", coordinator_url)
    print("Coordinator address was obtained through mDNS.")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print("\nDISCOVERY FAILED:", error)

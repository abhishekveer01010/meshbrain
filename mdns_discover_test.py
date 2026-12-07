
import time
import requests

from zeroconf import ServiceBrowser, ServiceListener, Zeroconf


SERVICE_TYPE = "_meshbrain._tcp.local."


class MeshBrainListener(ServiceListener):

    def __init__(self):
        self.discovered = {}

    def add_service(self, zeroconf, service_type, name):
        info = zeroconf.get_service_info(
            service_type,
            name,
            timeout=5000
        )

        if info:
            self.discovered[name] = info

            print("\nCoordinator discovered!")
            print("Service:", name)
            print("Addresses:", info.parsed_addresses())
            print("Port:", info.port)
            print("Properties:", info.properties)

    def update_service(self, zeroconf, service_type, name):
        self.add_service(zeroconf, service_type, name)

    def remove_service(self, zeroconf, service_type, name):
        self.discovered.pop(name, None)
        print("\nCoordinator service disappeared:", name)


def main():
    zeroconf = Zeroconf()
    listener = MeshBrainListener()

    browser = ServiceBrowser(
        zeroconf,
        SERVICE_TYPE,
        listener
    )

    print("Searching for MeshBrain coordinators...")
    print("Discovery window: 20 seconds")

    try:
        time.sleep(20)

        if not listener.discovered:
            print("\nNo MeshBrain coordinator discovered.")
            return

        for name, info in listener.discovered.items():
            addresses = info.parsed_addresses()
            path = info.properties.get(
                b"path", b"/health"
            ).decode("utf-8")

            for address in addresses:
                url = f"http://{address}:{info.port}{path}"

                print("\nTesting discovered endpoint:", url)

                try:
                    response = requests.get(
                        url,
                        timeout=5
                    )

                    print("HTTP status:", response.status_code)
                    print("Coordinator response:", response.json())

                    response.raise_for_status()

                except requests.RequestException as error:
                    print("Connection failed:", error)

    finally:
        browser.cancel()
        zeroconf.close()


if __name__ == "__main__":
    main()

import os

from pathlib import Path
import requests

WORKER_URL = "http://10.191.53.99:5001/execute"
API_TOKEN = os.environ.get("MESHBRAIN_TOKEN", "")
IMAGE_PATH = Path(r"C:\MeshBrain\meshbrain_ocr_test.jpg")

if not IMAGE_PATH.exists():
    print("ERROR: Test image not found.")
    print("Expected location:", IMAGE_PATH)
    raise SystemExit(1)

print("Sending image to Phone 2...")
print("Worker:", WORKER_URL)
print("Image:", IMAGE_PATH.name)

try:
    with IMAGE_PATH.open("rb") as image_file:
        response = requests.post(
            WORKER_URL,
            headers={
                "X-MeshBrain-Token": API_TOKEN
            },
            files={
                "image": (
                    IMAGE_PATH.name,
                    image_file,
                    "image/jpeg"
                )
            },
            timeout=90
        )

    print("\nHTTP Status:", response.status_code)

    try:
        result = response.json()
    except ValueError:
        print("Unexpected response:")
        print(response.text)
        raise SystemExit(1)

    if response.status_code != 200:
        print("Worker returned an error:")
        print(result)
        raise SystemExit(1)

    print("\nOCR RESULT")
    print("------------------------------")
    print("Node:", result["node_id"])
    print("Task:", result["task"])
    print("Status:", result["status"])
    print("Execution time:", result["execution_time_ms"], "ms")
    print("\nExtracted text:")
    print(result["text"])
    print("------------------------------")

except requests.exceptions.ConnectionError:
    print("ERROR: Cannot connect to Phone 2.")
    print("Check that the Flask server is running.")

except requests.exceptions.Timeout:
    print("ERROR: Request timed out.")

except requests.exceptions.RequestException as error:
    print("HTTP request failed:", error)

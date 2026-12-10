
import urllib.request
import json
import uuid

URL = "http://127.0.0.1:8000/jobs"

for i in range(100):
    job = {
        "id": str(uuid.uuid4()),
        "type": "text_processing",
        "payload": f"TaskFlow test job number {i}"
    }

    request = urllib.request.Request(
        URL,
        data=json.dumps(job).encode(),
        headers={"Content-Type": "application/json"},
        method="POST"
    )

    with urllib.request.urlopen(request) as response:
        print(f"Submitted job {i + 1}: {response.status}")

print("All 100 jobs submitted!")

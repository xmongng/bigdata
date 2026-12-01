"""Read-only smoke check by default. Pass --write to insert one synthetic test article."""
import argparse
import json
import os
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

INGESTION = os.environ.get("INGESTION_URL", "http://192.168.1.197:8000")
QUERY = os.environ.get("QUERY_URL", "http://192.168.1.197:8001")


def request(url, data=None, headers=None):
    with urlopen(Request(url, data=data, headers=headers or {}), timeout=10) as response:
        return response.status, json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Write one synthetic article and verify E2E")
    args = parser.parse_args()
    for base in (INGESTION, QUERY):
        status, _ = request(base + "/health")
        if status != 200:
            raise SystemExit("Health check failed for " + base)
    _, initial = request(QUERY + "/articles?limit=100")
    print("READ_OK", initial["count"])
    if not args.write:
        return
    article_id = "000-smoke-" + uuid4().hex
    lookup = QUERY + "/articles?" + urlencode({"article_id": article_id, "limit": 1})
    boundary = uuid4().hex
    payload = json.dumps({"article_id": article_id, "title": "Smoke test", "source": "synthetic"})
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"files\"; filename=\"smoke.json\"\r\n"
            f"Content-Type: application/json\r\n\r\n{payload}\r\n--{boundary}--\r\n").encode()
    started = time.monotonic()
    status, accepted = request(INGESTION + "/upload-files", body, {
        "Content-Type": "multipart/form-data; boundary=" + boundary
    })
    if status != 202 or accepted.get("status") != "accepted":
        raise SystemExit("POST did not confirm delivery")
    print("POST_202", article_id, round(time.monotonic() - started, 3))
    while time.monotonic() - started < 90:
        _, observed = request(lookup)
        if any(row["article_id"] == article_id and row["title"] == "Smoke test" for row in observed["articles"]):
            print("E2E_OK", article_id, round(time.monotonic() - started, 3))
            return
        time.sleep(2)
    raise SystemExit(f"Timed out waiting for {article_id}")


if __name__ == "__main__":
    main()

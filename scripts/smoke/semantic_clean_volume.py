"""Opt-in clean-volume API/model check using existing Compose and provisioner.

Creates one named test volume and a disposable API container; never indexes or
copies generation state. Leaves the downloaded test model volume for inspection.
"""

import argparse
import json
import subprocess
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--active-api-url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    if not args.execute:
        parser.error("explicit --execute required for disposable runtime resources")
    token = uuid.uuid4().hex[:12]
    volume = "tlcn-semantic-clean-" + token
    container = "tlcn-semantic-empty-api-" + token
    compose = [
        "docker",
        "compose",
        "--env-file",
        ".env",
        "-f",
        "infra/compose/compose.lakehouse.yaml",
        "-f",
        "infra/compose/compose.app.yaml",
    ]
    mount = volume + ":/var/lib/travel-qdrant"

    def run(arguments):
        result = subprocess.run(arguments, text=True, capture_output=True)
        if result.returncode:
            raise RuntimeError("Disposable check failed: " + result.stderr[-2000:])
        return result.stdout.strip()

    def get(base, path):
        try:
            with urlopen(base + path, timeout=15) as response:
                return response.status, json.loads(response.read())
        except HTTPError as error:
            return error.code, json.loads(error.read())

    try:
        run(
            compose
            + [
                "run",
                "--rm",
                "--no-deps",
                "-d",
                "--name",
                container,
                "-p",
                "127.0.0.1:0:8000",
                "-v",
                mount + ":ro",
                "api",
            ]
        )
        address = run(["docker", "port", container, "8000/tcp"]).splitlines()[0]
        base = "http://" + address
        for attempt in range(100):
            try:
                if get(base, "/health")[0] == 200:
                    break
            except (URLError, OSError):
                time.sleep(0.2)
        else:
            raise RuntimeError("disposable API did not start")
        code, status = get(base, "/api/v1/search/status")
        assert code == 200 and not status["ready"]
        assert get(base, "/api/v1/search/semantic?q=clean+hotel")[0] == 503
        print(
            json.dumps({"empty_volume": volume, "status": "FAIL_CLOSED_PASS"}),
            flush=True,
        )
    finally:
        # Only our unique disposable --rm container; no production service stop.
        subprocess.run(["docker", "stop", container], capture_output=True, check=False)

    init = (
        "from pathlib import Path;import os;"
        "p=Path('/var/lib/travel-qdrant');"
        "(p/'models').mkdir(exist_ok=True);"
        "os.chown(p,185,185);os.chown(p/'models',185,185)"
    )
    run(
        compose
        + [
            "run",
            "--rm",
            "--no-deps",
            "--user",
            "0:0",
            "-v",
            mount,
            "--entrypoint",
            "/usr/local/bin/python3.11",
            "spark",
            "-c",
            init,
        ]
    )
    provision = json.loads(
        run(
            compose
            + [
                "run",
                "--rm",
                "--no-deps",
                "-w",
                "/workspace",
                "-v",
                mount,
                "--entrypoint",
                "/usr/local/bin/python3.11",
                "spark",
                "-m",
                "scripts.qdrant.provision_minilm",
            ]
        ).splitlines()[-1]
    )
    preflight = json.loads(
        run(
            compose
            + [
                "run",
                "--rm",
                "--no-deps",
                "-w",
                "/workspace",
                "-v",
                mount,
                "-e",
                "OMP_NUM_THREADS=4",
                "-e",
                "MKL_NUM_THREADS=4",
                "--entrypoint",
                "/usr/local/bin/python3.11",
                "spark",
                "-m",
                "scripts.qdrant.minilm_preflight",
            ]
        ).splitlines()[-1]
    )
    _, active = get(args.active_api_url.rstrip("/"), "/api/v1/search/status")
    assert active["ready"] and preflight["status"] == "PASS"
    assert (
        provision["fingerprint"]
        == preflight["model_fingerprint"]
        == active["model_fingerprint"]
    )
    print(
        json.dumps(
            {
                "status": "PASS",
                "volume": volume,
                "provisioning": provision["status"],
                "preflight": preflight,
                "generation_state_copied": False,
                "indexing_executed": False,
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()

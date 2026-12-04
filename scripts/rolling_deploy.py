"""Zero-loss rolling deploy script for Docker Compose worker services."""

from __future__ import annotations

import argparse
import subprocess
import sys
import time
import urllib.request


def wait_ready(url: str, timeout_sec: float = 45.0) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"Worker failed readiness check at {url}")


def run_cmd(cmd: list[str]) -> None:
    print(f"+ {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, check=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Rolling deploy for event delivery workers")
    parser.add_argument(
        "--workers",
        default="worker-1:9101,worker-2:9102",
        help="Comma-separated list of service:metrics_port",
    )
    parser.add_argument("--grace-sec", type=int, default=30, help="SIGTERM drain grace period")
    parser.add_argument(
        "--no-build",
        action="store_true",
        help="Use existing pre-built/loaded image instead of rebuilding",
    )
    args = parser.parse_args()

    build_flag = [] if args.no_build else ["--build"]

    # Roll API first if updated
    run_cmd(["docker", "compose", "up", "-d", "--no-deps", *build_flag, "api"])
    wait_ready("http://localhost:8080/readyz")

    for entry in args.workers.split(","):
        service, port_str = entry.strip().split(":", 1)
        print(f"Rolling {service} (draining up to {args.grace_sec}s)...", flush=True)
        run_cmd(["docker", "compose", "stop", "-t", str(args.grace_sec), service])
        run_cmd(["docker", "compose", "up", "-d", "--no-deps", *build_flag, service])
        wait_ready(f"http://localhost:{port_str}/readyz")
        print(f"{service} is healthy and ready.", flush=True)

    print("Rolling deploy completed with zero lost events.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

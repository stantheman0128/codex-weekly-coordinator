"""Watch only the coordinator child we started. No PID discovery or process-name kills."""
import argparse
import http.client
import json
from pathlib import Path
import socket
import subprocess
import sys
import time


def healthy(port, pid):
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        client.request("GET", "/health")
        response = client.getresponse()
        payload = json.loads(response.read(4096))
        return response.status == 200 and payload.get("pid") == pid and payload.get("healthy") is True
    except (OSError, ValueError, AttributeError, http.client.HTTPException):
        return False
    finally:
        client.close()


def watch(child, port, interval=10, failures=6):
    missed = 0
    while True:
        try:
            return child.wait(timeout=interval)
        except subprocess.TimeoutExpired:
            pass
        missed = 0 if healthy(port, child.pid) else missed+1
        if missed >= failures and child.poll() is None:
            print("Coordinator unresponsive, recycling owned child", child.pid, file=sys.stderr, flush=True)
            child.terminate()
            return child.wait(timeout=10)


def supervise(history, port):
    failures = 0
    while True:
        # A manual server or another supervisor can already own this port.
        with socket.socket() as probe:
            probe.settimeout(1)
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        started = time.monotonic()
        child = subprocess.Popen([sys.executable, "-B", str(Path(__file__).with_name("usage_server.py")),
                                  "--history", str(history), "--port", str(port)],
                                 creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        code = watch(child, port)
        if code == 0:
            return
        failures = 0 if time.monotonic()-started > 300 else min(failures+1, 6)
        delay = min(60, 2**failures)
        print("Coordinator exited", code, "retry in", delay, file=sys.stderr, flush=True)
        time.sleep(delay)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--history", type=Path, required=True)
    parser.add_argument("--port", type=int, default=48761)
    args = parser.parse_args()
    supervise(args.history, args.port)

#!/usr/local/bin/python3
"""Operate the Mainnet private query server.

  check    Check CPU, memory, storage, and configuration offline.
  start    Sync published data and serve encrypted queries.
  alive    Check that the server answers and all five products are running.
  ready    Check all five products and show cache size while waiting.
  probe    Run encrypted lookups against public test records.
"""

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
from contextlib import closing
from http.client import HTTPConnection, HTTPException
from pathlib import Path

STATE = Path("/srv/wallet-pir-query")
SERVER = "/opt/pir/pir-query-server"
PROBE = "/opt/pir/probe/pir-probe"
PRODUCTS = {"enhance", "status", "transparent_history", "transaction_details", "receiver"}
GIB = 1024**3
METADATA_LIMIT = 2 * 1024**2
MIN_FREE_GIB = 20
COLD_VOLUME_GIB = 106


def cached_mib():
    # Each publication can link to existing objects. du counts each object once.
    kib = subprocess.check_output(["du", "-sk", STATE], stderr=subprocess.DEVNULL)
    return int(kib.split()[0]) // 1024


def check_host():
    flags = Path("/proc/cpuinfo").read_text().partition("\n\n")[0]
    required = "avx avx2 bmi1 bmi2 f16c fma abm movbe xsave pclmulqdq"
    missing = set(required.split()).difference(flags.split())
    if missing:
        sys.exit("PIR requires x86-64-v3 with PCLMULQDQ. Missing " + ", ".join(sorted(missing)))
    cgroup = Path("/sys/fs/cgroup")
    if not (cgroup / "cgroup.controllers").exists():
        sys.exit("PIR requires Docker with cgroup v2 for CPU and memory limits")
    quota, period = (cgroup / "cpu.max").read_text().split()
    if len(os.sched_getaffinity(0)) < 16 or (quota != "max" and int(quota) < 16 * int(period)):
        sys.exit("PIR requires at least 16 vCPUs")
    total = int(Path("/proc/meminfo").read_text().split()[1]) * 1024
    limit = (cgroup / "memory.max").read_text().strip()
    if limit == "max" or int(limit) < 92 * GIB or total < int(limit) + 12 * GIB:
        sys.exit("PIR needs a memory limit of at least 92 GiB and 12 GiB outside that limit")
    disk = shutil.disk_usage(STATE)
    cached = cached_mib() // 1024
    free_gib = MIN_FREE_GIB + max(0, COLD_VOLUME_GIB - cached)
    print(f"{STATE} has {cached} GiB cached and {disk.free // GIB} GiB free", flush=True)
    if disk.total < 500_000_000_000 or disk.free < free_gib * GIB or not os.access(STATE, os.W_OK):
        sys.exit(f"PIR needs writable {STATE} on a 500 GB filesystem with at least {free_gib} GiB free")


def management_report(path, statuses):
    with closing(HTTPConnection("127.0.0.1", 18081, timeout=3)) as connection:
        connection.request("GET", path)
        response = connection.getresponse()
        if response.status not in statuses:
            sys.exit(f"{path} returned HTTP {response.status}")
        body = response.read(METADATA_LIMIT + 1)
        if len(body) > METADATA_LIMIT:
            sys.exit(f"{path} response exceeds 2 MiB")
        return response.status, json.loads(body)


def alive():
    try:
        _, report = management_report("/health", (200,))
    except ConnectionRefusedError:
        sys.exit("PIR query server is not listening. Check docker compose logs pir")
    products = report.get("products") if isinstance(report, dict) else None
    if not isinstance(products, dict):
        sys.exit("PIR health report has no products")
    stopped = sorted(
        name for name in PRODUCTS
        if not isinstance(products.get(name), dict) or products[name].get("phase") != "running"
    )
    if stopped:
        sys.exit(f"PIR is not running {', '.join(stopped)}. Check the replica logs before restarting")
    print("All five PIR products are running")


def ready():
    try:
        status, report = management_report("/ready", (200, 503))
    except ConnectionRefusedError:
        sys.exit("PIR waiting for the query server to start. Check docker compose logs pir if this persists")
    products = report["products"]
    failed = sorted(name for name, product in products.items() if product.get("phase") == "failed")
    if failed:
        sys.exit(f"PIR failed for {', '.join(failed)}. Check the replica logs before restarting")
    waiting = PRODUCTS.copy()
    for name, product in products.items():
        if product.get("phase") == "running" and product.get("ready") is True:
            waiting.discard(name)
    if status != 200 or report["ready"] is not True or waiting:
        message = "PIR waiting for " + (", ".join(sorted(waiting)) or "the query server")
        try:
            message += f". {cached_mib():,} MiB cached"
        except (OSError, subprocess.CalledProcessError):
            # A publication can retire files during the count.
            pass
        sys.exit(message)
    print("All five PIR products are ready")


def run(action):
    if action == "alive":
        return alive()
    if action == "ready":
        return ready()
    address = socket.gethostbyname(socket.gethostname())
    if action == "probe":
        products = ",".join(sorted(PRODUCTS))
        os.execv(PROBE, [PROBE, "--server", f"http://{address}:8090", "--products", products])
        return
    check_host()
    config = json.loads(Path("/opt/pir/query-server.json").read_text())
    config["public_listen"] = f"{address}:8090"
    path = Path("/tmp/query-server.json")
    path.write_text(json.dumps(config))
    command = [SERVER, "--config", str(path)]
    if subprocess.call([*command, "--check"]):
        sys.exit("The PIR query server rejected the replica configuration")
    if action == "start":
        os.execv(SERVER, command)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("check", "start", "alive", "ready", "probe"))
    args = parser.parse_args()
    try:
        run(args.action)
    except (OSError, HTTPException, LookupError, TypeError, ValueError, AttributeError, subprocess.CalledProcessError) as error:
        sys.exit(f"PIR {args.action} failed. {error}")

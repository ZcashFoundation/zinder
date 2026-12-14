# OHTTP Regtest checks

## Check the private readers

Use the [gateway profile](../../../deploy/profiles/ohttp-gateway.env) with one
PostgreSQL writer and two stateless `light-wallet` readers. The test starts a
fresh Zebra node and mines 1,100 blocks. It waits for the writer and both
readers at that height. A container at the gateway's reserved address must
resolve both readers and open TCP connections to their compatibility ports.
Connections to Zebra, PostgreSQL, and the readers' operations ports must fail.

Run from the repository root with Python 3.11 or later. The model tests run
without Docker.

```bash
python3 -B scripts/wallet-clients/ohttp/test_fleet.py
```

The opt-in test needs Linux with local Docker Engine, Compose v2, direct
access to Docker bridges, Bash, curl, jq, and iproute2. Fetch the pinned
images once. The test itself never pulls images or publishes host ports.

```bash
(
  cd scripts/wallet-clients/ohttp
  python3 -B -c 'import fleet as f, subprocess
for image in (f.ZINDER_IMAGE, f.NODE_IMAGE, f.POSTGRES_IMAGE):
    subprocess.run(["docker", "pull", image], check=True)'
)
ZINDER_TEST_FLEET=1 python3 -B scripts/wallet-clients/ohttp/test_fleet.py
```

Only the gateway's reserved IPv4 address receives the per-client range quota
exception. The process limits stay at their defaults. The fixture enables
delayed `Ping` calls and disables stale-tip rejection because mining stops
between checks. Keep both overrides confined to this isolated network.

The test checks cleanup on success and after an interrupted start. It uses
one PostgreSQL instance without TLS and a shared volume for segments. Its
results cover local reader isolation. Hosted storage latency, an independent
relay, and a released wallet require [separate qualification](../../../docs/reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway).

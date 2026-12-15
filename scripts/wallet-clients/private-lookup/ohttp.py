"""Opt-in compact sync over a disposable relay and gateway on internal Docker networks."""

import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import tarfile
import tempfile
import time
import urllib.request

REVISION = 'ecf9134b2db8178837fa82f246833d2191b82219'
ARCHIVE = '0fd78c1a9d0d75bd13b4759873d8035fca68076c91d1d6dc92fe56bf51120588'
REDIS = 'redis@sha256:e7723ff73d963f5cc6d9c4643ea3d989527a402a319239054e9472a7fb9219a2'
DESCRIPTOR = Path(__file__).resolve().parents[3] / 'crates/zinder-proto/generated/lightwalletd_compat_descriptor.bin'


def build(scratch):
    archive = scratch / f'zodl-ohttp-{REVISION}.tar.gz'
    if archive.exists():
        data = archive.read_bytes()
    else:
        with urllib.request.urlopen(f'https://codeload.github.com/zodl-inc/zodl-ohttp/tar.gz/{REVISION}',
                                    timeout=60) as response:
            data = response.read()
    if hashlib.sha256(data).hexdigest() != ARCHIVE:
        raise RuntimeError('unexpected OHTTP source archive')
    if not archive.exists():
        archive.write_bytes(data)
    target = scratch / 'private-lookup-ohttp-build'
    with tempfile.TemporaryDirectory(dir=scratch) as root:
        with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as package:
            package.extractall(root, filter='data')
        for component in ('gateway', 'relay-simulator', 'e2e-client'):
            manifest = Path(root) / f'zodl-ohttp-{REVISION}' / component / 'Cargo.toml'
            # Keep each external executable on its own lockfile inside the checkout.
            with manifest.open('a') as out:
                out.write('\n[workspace]\n')
            subprocess.run(['cargo', 'build', '--locked', '--manifest-path', manifest,
                            '--target-dir', target], env=dict(os.environ, CARGO_PROFILE_DEV_DEBUG='0'),
                           check=True)
    return target / 'debug'


def compose(fixture, binaries):
    root = fixture.directory.parent / f"gateway-{fixture.anchor['height']}"
    root.mkdir()
    secret = secrets.token_hex(32)
    (root / 'relay_secrets').write_text('local=' + secret + '\n')
    (root / 'hpke_keys').write_text('1:' + secrets.token_hex(32) + '\n')
    (root / 'configs_signing_seed').write_text(secrets.token_hex(32) + '\n')
    (root / 'gateway.toml').write_text('''schema = 1
gateway_hosts = ["ohttp-gateway.example"]
[secrets]
relay_secrets = { file = "/gw/relay_secrets" }
hpke_keys = { file = "/gw/hpke_keys" }
configs_signing_seed = { file = "/gw/configs_signing_seed" }
[settings]
relay_secrets = { secret = "relay_secrets" }
hpke_keys = { secret = "hpke_keys" }
configs_signing_seed_hex = { secret = "configs_signing_seed" }
''')
    (root / 'host.toml').write_text('''schema = 1
[settings]
network = "regtest"
lwd_addr = "zinder-index:9067"
redis_url = "redis://127.0.0.1:6379/0"
redis_security_url = "redis://127.0.0.1:6379/1"
''')

    def service(name, **kwargs):
        return dict(image=fixture.runtime, user=f'{os.getuid()}:{os.getgid()}', cap_drop=['ALL'],
                    read_only=True, healthcheck={'disable': True}, pull_policy='never',
                    volumes=[f'{binaries / name}:/app:ro'], entrypoint=['/app'], **kwargs)

    # Redis listens only on the gateway's loopback. Only the relay joins both
    # the client network and the network leading to the gateway.
    services = dict(
        cache=dict(image=REDIS, user='10001:10001', cap_drop=['ALL'], read_only=True, tmpfs=['/data'],
                   entrypoint=['redis-server', '--bind', '127.0.0.1', '--save', '', '--appendonly', 'no'],
                   networks=['backend', 'gateway']),
        gateway=service('zodl-ohttp-gateway', network_mode='service:cache',
                        command=['--config', '/gw/gateway.toml', '--host-config', '/gw/host.toml']),
        relay=service('ohttp-relay-simulator', networks=['gateway', 'wallet'],
                      environment={'GATEWAY_URL': 'http://cache:8080/gateway', 'RELAY_SECRET': secret,
                                   'NETWORK': 'regtest', 'RUST_LOG': 'warn'}),
        client=service('ohttp-e2e', networks=['wallet'], profiles=['client'],
                       environment={'OHTTP_E2E_PLAIN_HTTP_RELAY': '1', 'OHTTP_E2E_KEY_CONFIG_SOURCE': 'plain',
                                    'OHTTP_E2E_EXPECT_OK': '1'}))
    services['gateway']['volumes'].append(f'{root}:/gw:ro')
    networks = dict(wallet={'internal': True}, gateway={'internal': True},
                    backend={'external': True, 'name': fixture.name + '_observability'})
    path = root.parent / 'ohttp.json'
    path.write_text(json.dumps(dict(services=services, networks=networks)))
    return ['docker', 'compose', '-f', path, '-p', fixture.name + '-transport']


def block_range(start, end):
    fields = f'start {{ height:{start} }} end {{ height:{end} }}'
    return subprocess.check_output(['protoc', f'--descriptor_set_in={DESCRIPTOR}',
                                    '--encode=cash.z.wallet.sdk.rpc.BlockRange'], input=fields.encode())


def capture(fixture, binaries):
    command = compose(fixture, binaries)
    report = dict(revision=REVISION, archive_sha256=ARCHIVE, redis=REDIS, attempts={}, ranges=[],
                  client='2.6.0', gateway='2.0.0', relay_simulator='2.0.0')

    def request(method, body=b''):
        frame = b'\0' + len(body).to_bytes(4, 'big') + body
        report['attempts'][method] = report['attempts'].get(method, 0) + 1
        return subprocess.run([*command, 'run', '--rm', '--no-deps', '-T', 'client',
                               'http://relay:8081/ohttp-configs', 'http://relay:8081/relay',
                               'ohttp-gateway.example', 'POST', '/cash.z.wallet.sdk.rpc.CompactTxStreamer/' + method,
                               '', 'grpc', frame.hex()], capture_output=True, timeout=100)

    def opened(response):
        response.check_returncode()
        data = re.search(rb'^hex: ([0-9a-f]+)$', response.stdout, re.M)
        if not data or b'a sealed response' not in response.stdout:
            raise RuntimeError('missing sealed OHTTP response or gRPC body')
        return bytes.fromhex(data[1].decode())

    def control(*args):
        subprocess.run([*command, *args], check=True, timeout=150)

    path = fixture.directory.parent / f"compact-{fixture.anchor['height']}.grpc"
    try:
        control('up', '-d')
        deadline = time.monotonic() + 45
        while (latest := request('GetLatestBlock')).returncode and time.monotonic() < deadline:
            time.sleep(0.5)
        with path.open('xb') as out:
            out.write(opened(latest))
            height = fixture.anchor['height']
            for start in range(1, height + 1, 5000):
                end = min(start + 4999, height)
                out.write(opened(request('GetBlockRange', block_range(start, end))))
                report['ranges'].append([start, end])
        control('stop', '--timeout', '2', 'relay')
        offline = request('GetLatestBlock')
        if offline.returncode != 1 or b'transport: could not connect' not in offline.stderr:
            raise RuntimeError('the disconnected OHTTP client did not report a transport error')
        report.update(relay_stopped='connection_failed', grpc_bytes=path.stat().st_size,
                      compact_sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        return path, report
    finally:
        control('down', '-v', '--remove-orphans', '--timeout', '3')

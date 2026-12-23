#!/usr/bin/env python3
"""Run the private history and transaction display check on an owned Regtest chain."""
import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import time
import tomllib
import urllib.request

from prepare import CLIENT, CLIENT_SHA256, stage_client

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
FIXTURE = ROOT / 'scripts/regtest-fixture.py'
SCRATCH = ROOT / '.tmp'
# Host-built test binaries can require a newer libc than the release image.
RUNTIME = 'debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0'
UNRELATED = 't26ovBdKAJLtrvBsE2QGF4nqBkEuptuPFZz'
# The fixture pays the test signer at 11 and 12. One coinbase per block from
# 11 through 10,009 gives the recent bucket one fewer than 10,000 records.
BEFORE = 10_009
# Three settled history shards and one display archive plus a recent window.
ARCHIVE_TIP = 13_289
ORDINARY = ('GetTransaction', 'GetTaddressTxids', 'GetTaddressTransactions', 'GetTaddressBalance',
            'GetTaddressBalanceStream', 'GetAddressUtxos', 'GetAddressUtxosStream')
CA_BUNDLE = '/etc/ssl/certs/ca-certificates.crt'
LOCAL = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def pir_check_command(isolated, *, bin_dir, image, runtime, network,
                      lightwalletd='http://127.0.0.1:9067', server='http://127.0.0.1:19090'):
    command = [*isolated, '--rm']
    if bin_dir is not None:
        command.extend([
            '-v', f'{Path(bin_dir) / "zinder"}:/zinder:ro',
            '-v', f'{CA_BUNDLE}:{CA_BUNDLE}:ro',
            '--entrypoint', '/zinder',
            runtime,
        ])
    else:
        command.append(image)
    command.extend([
        'pir', 'check', '--json',
        '--lightwalletd', lightwalletd,
        '--server', server,
        '--network', network,
    ])
    return command


def evaluate_pir_check(network, exit_code, stdout, expected_height=None):
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError as err:
        raise RuntimeError(f'pir check {network}: invalid JSON output (exit {exit_code})') from err
    require(isinstance(payload, dict), f'pir check {network}: expected JSON object')
    if payload.get('error') == 'client_setup':
        raise RuntimeError(f'pir check {network}: fixture failure (client_setup)')
    if network == 'zcash-regtest':
        require(exit_code == 0, f'pir check {network}: expected exit 0, got {exit_code}')
        require(payload.get('network') == 'zcash-regtest', f'pir check {network}: wrong reported network')
        if expected_height is not None:
            require(payload.get('tip_height') == expected_height, f'pir check {network}: tip height mismatch')
        require(payload.get('history', {}).get('status') == 'current'
                and payload.get('display', {}).get('status') == 'current',
                f'pir check {network}: expected both history and display current')
    elif network == 'zcash-mainnet':
        require(exit_code == 1, f'pir check {network}: expected exit 1, got {exit_code}')
        require(payload.get('error') == 'wrong_network',
                f'pir check {network}: expected top-level wrong_network error')
    elif network == 'zcash-testnet':
        require(exit_code == 1, f'pir check {network}: expected exit 1, got {exit_code}')
        require(payload.get('network') == 'zcash-testnet', f'pir check {network}: wrong reported network')
        require(payload.get('history', {}).get('status') == 'wrong_network'
                and payload.get('display', {}).get('status') == 'wrong_network',
                f'pir check {network}: expected both PIR statuses wrong_network')
    else:
        raise RuntimeError(f'unsupported pir check network: {network}')
    return {'exit_code': exit_code, 'report': payload}


def reconcile_wrong_network_counters(before_lwd, after_lwd, before_native, after_native):
    require(after_lwd >= before_lwd, 'lightwalletd listener counters reset')
    require(after_native >= before_native, 'native listener counters reset')
    delta_lwd = after_lwd - before_lwd
    delta_native = after_native - before_native
    expected_lwd = Counter({('GetLightdInfo', 'ok'): 3, ('GetLatestBlock', 'ok'): 2})
    require(not any(method in ORDINARY for (method, _) in delta_lwd),
            'unexpected identifying wallet RPC during private_lookup_wrong_network')
    require(delta_lwd == expected_lwd,
            f'unexpected lightwalletd method/status counts during private_lookup_wrong_network: {dict(delta_lwd)}')
    require(not any(delta_native.values()),
            f'unexpected native listener traffic during private_lookup_wrong_network: {dict(delta_native)}')
    return {
        'lightwalletd': {f'{method}:{code}': count for (method, code), count in sorted(delta_lwd.items())},
        'native_index': dict(delta_native),
    }


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def run(*args, data=None, timeout=120):
    return subprocess.run(args, input=data, text=True, stdout=subprocess.PIPE, check=True,
                          timeout=timeout, cwd=ROOT).stdout.strip()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def tx_digest(txid):
    return sha(bytes.fromhex(txid)[::-1])


def watch_input(script, txids, *, address=None, display_txid=None):
    if display_txid and display_txid not in txids:
        txids = [*txids, display_txid]
    markers = [script, script[6:-4], *txids]
    if address:
        markers.append(address.encode().hex())
    markers.extend(bytes.fromhex(t)[::-1].hex() for t in txids)
    markers += [s.encode().hex() for s in markers]
    return dict(script=script, markers=markers, display_txid=display_txid)


def build_environment():
    target = Path(os.environ.get('CARGO_TARGET_DIR', SCRATCH / 'private-lookup-build')).resolve()
    env = dict(os.environ, CARGO_TARGET_DIR=str(target))
    env.setdefault('CARGO_PROFILE_DEV_DEBUG', '0')
    return target, env


def build(*, service='zinder-pir-regtest', publisher_only=False):
    stage_client()
    target, env = build_environment()
    if not publisher_only and service == 'zinder-pir-regtest':
        subprocess.run(['cargo', 'build', '--locked', '-p', 'zinder-testkit', '--example',
                        'sign_test_spend', '--example', 'print_broadcast_test_address'],
                       cwd=ROOT, env=env, check=True)
    command = ['cargo', 'build', '--locked', '--manifest-path', HERE / 'Cargo.toml']
    if not publisher_only:
        command.extend(['--bin', 'zinder-private-wallet-regtest'])
    command.extend(['--bin', service])
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    return target / 'debug'


def build_zinder():
    revision = run('git', 'rev-parse', 'HEAD')
    require(re.fullmatch('[a-f0-9]{40}', revision), 'no full checkout commit for zinder, pass --image and --revision')
    target, env = build_environment()
    env['ZINDER_BUILD_GIT_COMMIT'] = revision
    subprocess.run(['cargo', 'build', '--locked', '-p', 'zinder', '--bin', 'zinder'], cwd=ROOT, env=env, check=True)
    return revision, target / 'debug'


class Fixture:
    def __init__(self, path, binaries, args):
        self.name = 'zinder-fixture-private-' + secrets.token_hex(6)
        self.directory = path / self.name
        self.build = binaries
        self.fixture = [sys.executable, FIXTURE, '--project', self.name, '--state-root', path]
        self.image = args.image
        self.revision = args.revision
        self.bin_dir = args.bin_dir
        self.ports = args.port_base
        self.report = {'schema_version': 5, 'network': 'zcash-regtest', 'cases': {}, 'publications': []}
        self.published_records = None

    def start(self):
        images = self.directory.parent / 'images.json'
        images.write_text(json.dumps({'zinder': self.image}))
        mounted = ['--bin-dir', self.bin_dir] if self.bin_dir else []
        run(*self.fixture, 'up', '--images', images, '--revision', self.revision, *mounted,
            '--port-base', str(self.ports), '--tip', '12', timeout=360)
        ready = self.ready()
        built = None
        if self.bin_dir:
            with (self.bin_dir / 'zinder').open('rb') as binary:
                built = hashlib.file_digest(binary, 'sha256').hexdigest()
        require(ready['binaries'].get('zinder', {}).get('sha256') == built, 'the fixture ran a different zinder CLI')
        self.node = ready['node_rpc']
        self.metrics = ready['compat_ops'] + '/metrics'
        require(self.node == f'http://127.0.0.1:{self.ports + 32}' and
                ready['compat_ops'] == f'http://127.0.0.1:{self.ports + 8}', 'wrong fixture ports')
        self.compose = ['docker', 'compose', '-p', self.name, '-f', self.directory / 'compose.json']
        index = run(*self.compose, 'ps', '-q', 'zinder-index')
        networks = json.loads(run('docker', 'inspect', '--format', '{{json .NetworkSettings.Networks}}', index))
        for network in networks.values():
            flags = run('docker', 'network', 'inspect', network['NetworkID'],
                        '--format', '{{.Internal}} {{.EnableIPv6}}')
            require(flags == 'true false', 'the wallet network must be isolated')
        binary = self.build / 'zinder-private-wallet-regtest'
        publisher = self.build / 'zinder-pir-regtest'
        self.isolated = ['docker', 'run', '--pull=missing', '--no-healthcheck',
                       '--label', 'io.zinder.private-lookup=' + self.name, '--network', 'container:' + index,
                       '--user', f'{os.getuid()}:{os.getgid()}', '--cap-drop=ALL', '--read-only',
                       '--tmpfs', '/tmp:rw,noexec,nosuid,size=400m', '-e', 'RAYON_NUM_THREADS=6']
        self.docker = [*self.isolated, '-v', f'{binary}:/probe:ro']
        state = self.directory.parent / 'publisher'
        state.mkdir(mode=0o700)
        self.service = [*self.docker, '-v', f'{publisher}:/publisher:ro', '-v', f'{state}:/state',
                        '--entrypoint', '/publisher']
        self.docker.extend(['--entrypoint', '/probe'])
        self.runtime = RUNTIME
        lock = (HERE / 'Cargo.lock').read_bytes()
        versions = {p['name']: p['version'] for p in tomllib.loads(lock.decode())['package']
                    if p['name'].startswith('zakura-pir-')}
        self.report['fixture'] = {
            'ready_sha256': sha((self.directory / 'ready.initial.json').read_bytes()),
            'zinder_version': ready['health']['serve']['version'], 'pir_versions': versions,
            'zinder_revision': ready['zinder_commit'], 'zinder_binary_sha256': built,
            'zinder_image': ready['images']['zinder'],
            'probe_runtime': self.runtime,
            'node_image': ready['node_image'], 'node_build': self.rpc('getinfo')['build'],
            'activation_schedule_sha256': ready['activation_schedule_sha256'],
            'probe_sha256': sha(binary.read_bytes()), 'cargo_lock_sha256': sha(lock),
            'publisher_sha256': sha(publisher.read_bytes()), 'publisher_rpc': '127.0.0.1:9102',
            'publisher_index_ops': '127.0.0.1:9105', 'publisher_node_rpc': 'node:39232',
            'client_archive_sha256': CLIENT_SHA256,
            'client_manifest_sha256': sha((SCRATCH / CLIENT / 'Cargo.toml').read_bytes()),
            'peer_count': 0, 'internal_networks': True, 'first_covered_height': 11,
            'wallet_rpc': '127.0.0.1:9067', 'pir_http': '127.0.0.1:19090',
        }

    def close(self):
        # A terminated docker client can leave its container running.
        try:
            ids = run('docker', 'ps', '-aq', '--filter', 'label=io.zinder.private-lookup=' + self.name)
            if ids:
                run('docker', 'rm', '-f', *ids.splitlines())
        finally:
            if (self.directory / 'state.json').exists():
                run(*self.fixture, 'down')

    def ready(self):
        ready = json.loads((self.directory / 'ready.json').read_text())
        require(ready['network'] == 'zcash-regtest' and ready['zinder_commit'] == self.revision
                and ready['project'] == self.name and ready['isolation']['peer_count'] == 0
                and ready['isolation']['default_ipv4_route'] is False, 'unexpected network, project, or revision')
        return ready

    def rpc(self, method, *params):
        body = json.dumps(dict(jsonrpc='2.0', id=1, method=method, params=params)).encode()
        request = urllib.request.Request(self.node, body, {'Content-Type': 'application/json'})
        with LOCAL.open(request, timeout=45) as response:
            reply = json.load(response)
        require(not reply.get('error'), f'Regtest {method} failed')
        return reply['result']

    def fence(self, height, *, timeout=180):
        run(*self.fixture, 'status', '--timeout', str(timeout), timeout=timeout + 60)
        ready = self.ready()
        require(ready['current_tip'] == height, 'unexpected Regtest height')
        self.anchor = {'height': height, 'hash': ready['current_hash']}
        started = time.monotonic()
        observed = json.loads(run(*self.docker, '--rm', '-i', self.runtime, 'wait', data=json.dumps(self.anchor)))
        self.report.setdefault('anchors', []).append(dict(
            self.anchor, tip_reads=observed['grpc']['GetLatestBlock'],
            wait_ms=round((time.monotonic() - started) * 1000)))

    def start_publisher(self):
        self.before_ranges = self.native_ranges()
        self.publisher = run(*self.service, '-d', self.runtime, '--rpc', '127.0.0.1:9102',
                             '--index-ops', '127.0.0.1:9105', '--node-rpc', 'node:39232',
                             '--state', '/state/publisher.sqlite3')
        self.started = run('docker', 'inspect', '-f', '{{.State.StartedAt}}', self.publisher)

    def wait_publisher(self, state, old_maps=None):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if run('docker', 'inspect', '-f', '{{.State.Running}} {{.State.StartedAt}}',
                   self.publisher) != f'true {self.started}':
                run('docker', 'logs', '--tail', '5', self.publisher)
                raise RuntimeError('publisher stopped or restarted')
            probe = ['docker', 'exec', '-i', self.publisher, '/probe']
            status = json.loads(run(*probe, 'status', timeout=10))
            if status['state'] == state and (state != 'ready' or
                    all(status['publication'][k] == v for k, v in self.anchor.items())):
                checked = json.loads(run(*probe, 'verify', data=json.dumps(old_maps), timeout=20))
                require(checked['state'] == state and checked.get('publication') == status.get('publication'),
                        'publication changed while checking the maps')
                return checked
            time.sleep(0.25)
        run('docker', 'logs', '--tail', '5', self.publisher)
        raise RuntimeError(f"publisher did not reach {state}, last status was {status['state']}")

    def stop_publisher(self, sig='SIGTERM'):
        if sig == 'SIGKILL':
            run('docker', 'kill', self.publisher)
        else:
            run('docker', 'stop', '--signal', sig, '--timeout', '15', self.publisher)
        code = run('docker', 'wait', self.publisher)
        require(code == ('137' if sig == 'SIGKILL' else '0'), 'unexpected publisher exit status')
        self.published_records = None

    def restart_publisher(self, sig):
        self.stop_publisher(sig)
        self.start_publisher()
        previous = self.report['publications'][-1]
        status = self.wait_publisher('ready', previous['maps'])
        view = status['publication']
        require(view['read_from'] is None and status['maps'] == previous['maps']
                and all(previous[k] == view[k] for k in ('generation', 'height', 'hash', 'records')),
                'reopening publisher state changed or refetched the publication')
        for product, entries in status['maps'].items():
            require(view[product] == dict(reused=0, built=0, loaded=len(entries)),
                    f'{product} was rebuilt after a restart')
        self.published_records = view['records']
        self.report.setdefault('restarts', []).append(dict(view, signal=sig, maps=status['maps'],
                                                            listener=self.check_ranges(0)))
        print(f"Restored generation {view['generation']} after {sig}", file=sys.stderr, flush=True)

    def published(self, count, *, read_from=None):
        publications = self.report['publications']
        previous = publications[-1] if publications else None
        status = self.wait_publisher('ready', previous['maps'] if previous else None)
        view = status['publication']
        require(view['records'] == count, 'unexpected record count')
        if previous:
            require(view['generation'] > previous['generation'], 'publisher reused a generation')
            first_changed = read_from if read_from is not None else previous['height'] + 1
            require(view['read_from'] == first_changed, 'wrong start height for the replacement range')
        else:
            require(view['generation'] == 1 and view['read_from'] == 1, 'unexpected first publication')
        for name, entries in status['maps'].items():
            archives = [s for s in previous['maps'][name] if s['sealed']] if previous else []
            require(entries[:len(archives)] == archives, f'{name} archive changed')
            require(view[name] == dict(reused=len(archives), built=len(entries) - len(archives), loaded=0),
                    f'{name} did not reuse exactly the sealed revisions')
        self.published_records = count
        delivered = self.check_ranges(view['height'] - view['read_from'] + 1)
        publications.append(dict(view, maps=status['maps'], listener=delivered))
        print(f"Published generation {view['generation']} at height {view['height']}",
              file=sys.stderr, flush=True)

    def check_recovery(self):
        run(*self.compose, 'stop', '--timeout', '5', 'zinder-serve')
        try:
            self.wait_publisher('unavailable')
        finally:
            run(*self.compose, 'start', 'zinder-serve')
        self.fence(self.anchor['height'])
        active = self.wait_publisher('ready')
        previous = self.report['publications'][-1]
        require(all(previous[k] == v for k, v in active['publication'].items()) and active['maps'] == previous['maps'],
                'source recovery changed the publication at the same tip')
        require(not any(self.native_ranges().values()), 'publisher refetched blocks after source recovery')
        self.report['recovery'] = dict(source_stopped='both_maps_unavailable', same_process=True,
                                       same_generation=True)

    @contextmanager
    def frozen(self, count, fixture='publish'):
        container = run(*self.docker, '-d', self.runtime, fixture)
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                line = run('docker', 'logs', container)
                if line:
                    view = json.loads(line)
                    expected = dict(self.anchor, records=count, generation=1, read_from=1)
                    require(all(view[k] == v for k, v in expected.items()),
                            'publication differs from the node anchor or expected record count')
                    break
                require(run('docker', 'inspect', '-f', '{{.State.Running}}', container) == 'true',
                        'publisher stopped before it could serve queries')
                time.sleep(0.25)
            else:
                raise RuntimeError('publisher readiness timed out')
            yield count
        finally:
            run('docker', 'rm', '-f', container)

    def samples(self, surface):
        with LOCAL.open(self.metrics, timeout=5) as response:
            metrics = response.read().decode()
        for line in metrics.splitlines():
            if line.startswith(('zinder_wallet_rpc_requests_total{', 'zinder_wallet_rpc_block_range_blocks_sum{')):
                labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
                if labels['surface'] == surface:
                    yield line.partition('{')[0], labels['method'], int(float(line.rsplit(' ', 1)[1]))

    def counters(self):
        counts = Counter()
        for metric, method, value in self.samples('lightwalletd'):
            if metric == 'zinder_wallet_rpc_requests_total':
                counts[method] += value
        return counts

    def request_status_counters(self, surface='lightwalletd'):
        with LOCAL.open(self.metrics, timeout=5) as response:
            metrics = response.read().decode()
        counts = Counter()
        for line in metrics.splitlines():
            if line.startswith('zinder_wallet_rpc_requests_total{'):
                labels = dict(re.findall(r'(\w+)="([^"]*)"', line))
                if labels.get('surface') == surface:
                    require('method' in labels and 'grpc_code' in labels,
                            'missing method or grpc_code label in listener metrics')
                    counts[(labels['method'], labels['grpc_code'])] += int(float(line.rsplit(' ', 1)[1]))
        return counts

    def run_pir_check(self, network):
        cmd = pir_check_command(
            self.isolated,
            bin_dir=self.bin_dir,
            image=self.image,
            runtime=self.runtime,
            network=network,
        )
        completed = subprocess.run(
            cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            check=False, timeout=60, cwd=ROOT,
        )
        return completed.returncode, completed.stdout.strip()

    def check_wrong_network(self):
        before_lwd = self.request_status_counters('lightwalletd')
        before_native = self.native_ranges()
        checks = {}
        for network in ('zcash-regtest', 'zcash-mainnet', 'zcash-testnet'):
            code, stdout = self.run_pir_check(network)
            checks[network] = evaluate_pir_check(network, code, stdout, expected_height=self.anchor['height'])
        after_lwd = self.request_status_counters('lightwalletd')
        after_native = self.native_ranges()
        reconciled = reconcile_wrong_network_counters(before_lwd, after_lwd, before_native, after_native)
        self.report.setdefault('diagnostics', {})['private_lookup_wrong_network'] = {
            'height': self.anchor['height'],
            'hash': self.anchor['hash'],
            'checks': checks,
            'listener': reconciled,
        }
        print(f'private_lookup_wrong_network | passed | height {self.anchor["height"]}',
              file=sys.stderr, flush=True)

    def native_ranges(self):
        totals = Counter()
        for metric, method, value in self.samples('native_index'):
            if method == 'CompactBlocksInRange':
                totals['calls' if metric == 'zinder_wallet_rpc_requests_total' else 'blocks'] += value
            elif method == 'Transaction' and metric == 'zinder_wallet_rpc_requests_total':
                totals['transactions'] += value
        return totals

    def check_ranges(self, expected):
        after = self.native_ranges()
        require(after >= self.before_ranges, 'native listener counters reset')
        delta = after - self.before_ranges
        require(delta['blocks'] == expected and bool(delta['calls']) == bool(expected),
                f"expected {expected} compact blocks, native listener delivered {delta['blocks']}")
        require(expected or not delta['transactions'], 'publisher refetched a transaction at an unchanged tip')
        return dict(calls=delta['calls'], blocks=delta['blocks'], transactions=delta['transactions'])

    def observe(self, action, data, *mounts):
        before = self.counters()
        out = run(*self.docker, '--rm', '-i', *mounts, self.runtime, action, data=json.dumps(data))
        result = json.loads(out)
        after = self.counters()
        require(after >= before, 'listener counters reset')
        delta = after - before
        attempts = result['attempts']
        require(attempts['refused'] == 0 and attempts['grpc'] == dict(delta),
                'unauthorized request or mismatch between client attempts and listener counters')
        result['listener'] = dict(delta)
        result['listener'].update({m: delta[m] for m in ORDINARY})
        return result

    def sync(self, case, db, status, *, empty=False, relayed=None, frozen=None, display_txid=None):
        wallet = self.directory.parent / db
        wallet.mkdir(mode=0o700, exist_ok=True)
        script = self.script if not empty else '76a914' + '77' * 20 + '88ac'
        watch = watch_input(script, self.txids, address=self.address, display_txid=display_txid)
        mounts = ['-v', f'{wallet}:/wallet']
        if relayed:
            mounts.extend(['-v', f'{relayed}:/compact.grpc:ro'])
        action = 'sync-relayed' if relayed else 'sync'
        if frozen is not None:
            action = 'sync-frozen'
        result = self.observe(action, watch, *mounts)
        counts = result['listener']
        if relayed:
            require(not result['attempts']['grpc'], 'wallet retried a relayed read directly')
        else:
            require(counts.get('GetBlockRange', 0) > 0 and counts.get('GetLatestBlock') == 1,
                    f'{case}: missing compact sync')
        require(not any(counts[m] for m in ORDINARY), f'{case}: unexpected wallet RPCs')
        require(all(result[k] == v for k, v in self.anchor.items()), f'{case}: wallet anchor mismatch')
        observed = result['wallet']
        require(observed['status'] == status, f"{case}: got {observed['status']}, expected {status}")
        if status != 'complete':
            require('state' not in observed and 'display' not in observed, f'{case}: exposed incomplete state')
        result['published_records'] = frozen if frozen is not None else self.published_records
        result['source'] = 'frozen' if frozen is not None else 'follower'
        self.report['cases'][case] = result
        print(f'{case} | {status} | height {result["height"]}', file=sys.stderr, flush=True)
        return observed, result['attempts']

    def coins(self):
        return self.rpc('getaddressutxos', {'addresses': [self.address]})

    def prepare_replacement(self):
        # A reorg can return the spend to Zebra's mempool. Mine the winning
        # branch before broadcast, with its fork one block below the spend
        # so the two invalidations have distinct heights.
        run(*self.compose, 'pause', 'zinder-index')
        try:
            parent, tip = self.rpc('generatetoaddress', 2, UNRELATED)
            self.rpc('invalidateblock', parent)
            original, = self.rpc('generatetoaddress', 1, UNRELATED)
            require(original != parent, 'expected a distinct branch before the spend')
            return parent, tip
        finally:
            run(*self.compose, 'unpause', 'zinder-index')

    def expected(self, funds, spend=None):
        def tx(u):
            return {'tx': tx_digest(u['txid']), 'value': u['satoshis']}
        coins = self.coins()
        return {
            'received': [dict(tx(u), height=u['height']) for u in funds],
            'spent': [spend] if spend else [],
            'unspent': [dict(tx(u), index=u['outputIndex']) for u in coins],
            'balance': sum(u['satoshis'] for u in coins),
        }

    def relay_restore(self, binaries, expected, display, *, case='relay_restore'):
        import ohttp

        before = self.counters()
        compact, report = ohttp.capture(self, binaries)
        after = self.counters()
        delta = after - before
        require(after >= before and delta['GetLatestBlock'] and delta['GetBlockRange']
                and not any(delta[m] for m in ORDINARY), 'unexpected gateway RPCs')
        report['listener'] = dict(delta)
        report['listener'].update({m: delta[m] for m in ORDINARY})
        self.report[{'relay_restore': 'ohttp', 'relay_archive': 'ohttp_archive',
                     'relay_shielding': 'ohttp_shielding'}[case]] = report
        archive = case == 'relay_archive'
        restored, calls = self.sync(case, case, 'complete', relayed=compact,
                                    display_txid=self.txids[0] if archive else None)
        require(restored['state'] == expected and restored['display'] == display
                and calls['history_queries'] > 0 and calls['display_queries'] == 2
                and calls['archive_queries'] == (2 if archive else 0),
                'restore from relayed compact blocks did not match the node')

    def mine_to(self, height):
        while (remaining := height - self.rpc('getblockcount')) > 0:
            n = min(remaining, 500)
            require(len(self.rpc('generatetoaddress', n, UNRELATED)) == n, 'incomplete mining batch')

    def check_archives(self, funds, raw, spend_id, spent, display, transport):
        self.stop_publisher()
        if spend_id not in self.rpc('getrawmempool'):
            try:
                require(self.rpc('sendrawtransaction', raw) == spend_id, 'wrong transaction returned')
            except RuntimeError:
                # Zebra can re-admit the displaced transaction during submission.
                if spend_id not in self.rpc('getrawmempool'):
                    raise
        mined, = self.rpc('generatetoaddress', 1, UNRELATED)
        block = self.rpc('getblock', mined, 1)
        require(block['tx'][1:] == [spend_id] and self.coins() == funds[1:],
                'the original spend did not mine again on the winning branch')
        self.mine_to(ARCHIVE_TIP)
        self.fence(ARCHIVE_TIP, timeout=900)
        self.start_publisher()
        self.published(ARCHIVE_TIP - 9)
        maps = self.report['publications'][-1]['maps']
        require([s['end'] for s in maps['history'] if s['sealed']] == [4096, 8192, 12288]
                and [s['end'] for s in maps['display'] if s['sealed']] == [BEFORE + 1]
                and maps['display'][-1]['start'] <= BEFORE + 1,
                'missing sealed history or overlapping display coverage')
        expected = self.expected(funds, dict(spent, height=block['height']))
        recent = dict(display, height=block['height'])
        first = funds[0]
        coinbase = self.rpc('getblock', self.rpc('getblockhash', first['height']), 2)['tx'][0]
        require(coinbase['txid'] == first['txid'] and first['outputIndex'] == 0,
                'first receipt does not match the first coinbase output')
        archived = dict(result='found', coinbase=True, inputs=0, outputs=len(coinbase['vout']),
                        shielded=False, mixed_funding=False,
                        tx=tx_digest(first['txid']),
                        height=first['height'], value=first['satoshis'], fee=0, source=None,
                        destination=sha(bytes.fromhex(self.script)), missing='absent_in_shard')
        self.report['expected'].update(remined=expected, recent=recent, archived=archived)
        current, calls = self.sync('resume_after_gap', 'live', 'complete')
        require(current['state'] == expected and current['display'] == recent
                and calls['display_queries'] == 2 and calls['archive_queries'] == 0,
                'recent spend missing after resuming from the journal')
        for case in ('archived_receipt', 'reopened_archive'):
            if case == 'reopened_archive':
                self.before_ranges = self.native_ranges()
                self.mine_to(ARCHIVE_TIP + 1)
                self.fence(ARCHIVE_TIP + 1)
                self.published(ARCHIVE_TIP + 1 - 9)
                self.restart_publisher('SIGTERM')
            recovered, calls = self.sync(case, case, 'complete', display_txid=first['txid'])
            require(recovered['state'] == expected, f'{case}: incorrect ledger after archive promotion')
            require(recovered['display'] == archived, f'{case}: archive disagrees with mined coinbase')
            require(calls['history_queries'] > 0 and calls['archive_queries'] == calls['display_queries'] == 2,
                    f'{case}: expected both lookups against the sealed display archive')
        if transport:
            self.relay_restore(transport, expected, archived, case='relay_archive')

    def check_shielding(self, funds, transport):
        coin = funds[1]
        height = ARCHIVE_TIP + 2
        raw = run(self.build / 'examples/sign_test_spend', self.node, 'ironwood',
                  coin['txid'], str(coin['outputIndex']), str(coin['satoshis']), timeout=360)
        self.before_ranges = self.native_ranges()
        txid = self.rpc('sendrawtransaction', raw)
        self.txids.append(txid)
        block_hash, = self.rpc('generatetoaddress', 1, UNRELATED)
        self.fence(height)
        tx = next(t for t in self.rpc('getblock', block_hash, 2)['tx'] if t['txid'] == txid)
        vin, = tx['vin']
        balance = tx['ironwood']['valueBalanceZat']
        require((vin['txid'], vin['vout']) == (coin['txid'], coin['outputIndex'])
                and -coin['satoshis'] < balance < 0 and not tx['vout'] and not self.coins(),
                'expected the remaining coinbase to fund a shielded note')
        expected = self.expected(funds)
        expected['spent'] = self.report['expected']['remined']['spent'] + [
            dict(tx=tx_digest(txid), height=height, value=coin['satoshis'],
                 previous=tx_digest(coin['txid']), index=coin['outputIndex'])]
        display = dict(result='found', tx=tx_digest(txid), height=height, coinbase=False,
                       shielded=True, mixed_funding=False, inputs=1, outputs=0,
                       fee=coin['satoshis'] + balance, source=sha(bytes.fromhex(self.script)),
                       value=None, destination=None, missing='absent_in_shard')
        self.report['expected'].update(shielding=expected, shielding_display=display,
                                       ironwood_value_balance_zat=balance)
        self.published(height - 8)
        require(self.report['publications'][-1]['listener']['transactions'] == 1,
                'expected one pinned publisher read for the missing fee')
        for case, db in [('shielding', 'live'), ('reopened_shielding', 'fresh-shielding')]:
            if case == 'reopened_shielding':
                self.restart_publisher('SIGTERM')
            recovered, calls = self.sync(case, db, 'complete')
            require(recovered['state'] == expected and recovered['display'] == display
                    and calls['history_queries'] > 0 and calls['display_queries'] == 2,
                    f'{case}: shielding spend or fee disagrees with the mined transaction')
        if transport:
            self.relay_restore(transport, expected, display, case='relay_shielding')

    def run(self, transport=None):
        self.address = run(self.build / 'examples/print_broadcast_test_address')
        funds = self.coins()
        require([u['height'] for u in funds] == [11, 12], 'expected two test coinbases')
        first = funds[0]
        self.script = first['script']
        self.txids = [u['txid'] for u in funds]
        print('Mining unrelated Regtest coinbases to reach the display privacy floor', file=sys.stderr)
        self.mine_to(BEFORE - 1)
        parent, replacement = self.prepare_replacement()
        self.fence(BEFORE, timeout=900)
        require(self.coins() == funds, 'another output credited the watched wallet')
        initial = self.expected(funds)
        self.report['expected'] = {'initial': initial}
        self.start_publisher()
        self.published(9999)
        old, calls = self.sync('initial', 'live', 'complete')
        require(old['state'] == initial and old['display']['result'] == 'below_floor'
                and calls['display_queries'] == 0 and calls['history_queries'] > 0,
                'wrong initial ledger or a display query below the privacy floor')
        empty, _ = self.sync('empty', 'empty', 'complete', empty=True)
        require(empty['state'] == dict(received=[], spent=[], unspent=[], balance=0)
                and empty['covered_through'] == BEFORE, 'empty watch set did not have complete coverage')

        self.restart_publisher('SIGKILL')
        with self.frozen(9999) as old_count:
            self.before_ranges = self.native_ranges()
            raw = run(self.build / 'examples/sign_test_spend', self.node, 'transparent',
                      first['txid'], str(first['outputIndex']), str(first['satoshis']))
            spend_id = self.rpc('sendrawtransaction', raw)
            self.txids.append(spend_id)
            block_hash, = self.rpc('generatetoaddress', 1, UNRELATED)
            self.fence(BEFORE + 1)
            block = self.rpc('getblock', block_hash, 2)
            spend = next(t for t in block['tx'] if t['txid'] == spend_id)
            vin, = spend['vin']
            vout, = spend['vout']
            require((vin['txid'], vin['vout']) == (first['txid'], first['outputIndex'])
                    and self.coins() == funds[1:], 'wrong mined spend or remaining UTXO')
            behind, calls = self.sync('one_block_behind', 'live', 'behind', frozen=old_count)
            require(behind['covered_through'] < block['height'] and calls['pir_get'] > 0,
                    'stale publication appeared current')

        spent = dict(tx=tx_digest(spend_id), height=block['height'], value=first['satoshis'],
                     previous=tx_digest(first['txid']), index=first['outputIndex'])
        expected = self.expected(funds, spent)
        display = dict(result='found', coinbase=False, inputs=1, outputs=1, tx=tx_digest(spend_id),
                       shielded=False, mixed_funding=False,
                       height=block['height'], value=vout['valueZat'], fee=first['satoshis'] - vout['valueZat'],
                       source=sha(bytes.fromhex(self.script)), destination=sha(bytes.fromhex(vout['scriptPubKey']['hex'])),
                       missing='absent_in_shard')
        self.report['expected'].update(after_spend=expected, display=display)
        self.published(10001)
        self.check_wrong_network()
        with self.frozen(10001, 'omit-receive') as corrupt_count:
            partial, _ = self.sync('missing_receive', 'incomplete', 'unresolved', frozen=corrupt_count)
            require(partial['unresolved'] == 1, 'missing output did not leave an unresolved spend')
        for case, db in [('catch_up', 'live'), ('fresh_restore', 'restore')]:
            current, calls = self.sync(case, db, 'complete')
            require(current['state'] == expected and current['display'] == display
                    and calls['history_queries'] > 0 and calls['display_queries'] == 2,
                    f'{case}: expected private history, mined display, and one missing record')
        if transport:
            self.relay_restore(transport, expected, display)

        # The 10,000 coinbases alone meet the recent display privacy floor.
        with self.frozen(10000, 'omit-spend-display') as gap_count:
            gap, calls = self.sync('missing_spend_display', 'display-gap', 'complete', frozen=gap_count)
            require(gap['state'] == expected and gap['display'] == dict(result='absent_in_shard')
                    and calls['history_queries'] > 0 and calls['display_queries'] == 1,
                    'a missing display record changed the ledger or skipped its private query')
        with self.frozen(10001) as displaced_count:
            shown, calls = self.sync('display_restored', 'display-gap', 'complete', frozen=displaced_count)
            require(shown['state'] == expected and shown['display'] == display
                    and calls['display_queries'] == 2,
                    'the same wallet did not display the spend once its record was published')
            self.before_ranges = self.native_ranges()
            self.rpc('invalidateblock', block_hash)
            rewound_to = self.rpc('getblockcount')
            require(rewound_to == BEFORE, 'node did not rewind')
            self.wait_publisher('unavailable')
            self.published_records = None
            _, calls = self.sync('pending_replacement', 'live', 'unavailable')
            require(calls['pir_get'] > 0 and not calls['history_queries'] and not calls['display_queries'],
                    'wallet queried a displaced publication')
            self.report['cases']['pending_replacement']['node_height'] = rewound_to
            returned = spend_id in self.rpc('getrawmempool')
            self.rpc('reconsiderblock', parent)
            self.fence(BEFORE + 1)
            require(self.anchor['hash'] == replacement != block_hash
                    and self.rpc('getblockhash', BEFORE) == parent,
                    'node did not select the prepared branch')
            require(len(self.rpc('getblock', replacement, 1)['tx']) == 1 and self.coins() == funds,
                    'expected a coinbase-only block and both confirmed receipts')
            self.report['reorg'] = dict(parent=parent, tip=replacement, spend_in_mempool=returned,
                                        fork_height=BEFORE - 1, replacement_transactions=1)
            self.sync('conflicting_anchor', 'live', 'anchor_conflict', frozen=displaced_count)

        self.published(10000, read_from=BEFORE)
        self.check_recovery()
        restored, calls = self.sync('replacement', 'live', 'complete')
        sealed = max(s['end'] for s in self.report['publications'][-1]['maps']['history'] if s['sealed'])
        require(restored['state'] == initial and restored['rollback'] == sealed,
                'wallet did not resume at the last sealed boundary and restore both receipts')
        require(restored['display']['result'] == 'found' and calls['display_queries'] == 2,
                'display query failed at the exact privacy floor')
        self.check_archives(funds, raw, spend_id, spent, display, transport)
        self.check_shielding(funds, transport)
        self.stop_publisher('SIGINT')
        _, calls = self.sync('offline', 'live', 'unavailable')
        require(calls['pir_get'] > 0, 'no attempt to reach the stopped service')
        control = self.observe('control', bytes.fromhex(first['txid'])[::-1].hex())
        require(control['listener']['GetTransaction'] == 1, 'identifying control was not detected')
        self.report['positive_control'] = control


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-publisher', action='store_true',
                        help='build only the independent Regtest publisher and print its path')
    parser.add_argument('--ohttp', action='store_true', help='also restore from compact blocks fetched through a local OHTTP relay')
    parser.add_argument('--port-base', type=int, default=27400,
                        help='first port in the disposable fixture range (default %(default)s)')
    parser.add_argument('--output', type=Path, help='new report file, defaults to a unique file in .tmp/')
    parser.add_argument('--image', help='candidate Zinder image instead of this checkout build, requires --revision')
    parser.add_argument('--revision', help='full candidate commit, requires --image')
    args = parser.parse_args()
    if args.build_publisher:
        if len(sys.argv) != 2:
            parser.error('use --build-publisher on its own')
        SCRATCH.mkdir(exist_ok=True)
        print(build(publisher_only=True) / 'zinder-pir-regtest')
        return
    if bool(args.image) != bool(args.revision) or (args.revision and not re.fullmatch('[a-f0-9]{40}', args.revision)):
        parser.error('pass both --image and a full --revision, or neither')
    os.umask(0o077)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit('interrupted'))
    SCRATCH.mkdir(exist_ok=True)
    output = args.output or SCRATCH / f'private-lookup-{secrets.token_hex(6)}.json'
    if output.exists() or not output.parent.is_dir():
        parser.error('choose a new report file in an existing directory')
    args.bin_dir = None
    if not args.image:
        args.revision, args.bin_dir = build_zinder()
        args.image = RUNTIME
    binaries = build()
    transport = None
    if args.ohttp:
        import ohttp
        transport = ohttp.build(SCRATCH)
    with tempfile.TemporaryDirectory(dir=SCRATCH) as path:
        fixture = Fixture(Path(path), binaries, args)
        try:
            fixture.start()
            fixture.run(transport)
        finally:
            fixture.close()
    with output.open('x') as out:
        json.dump(fixture.report, out, indent=2, sort_keys=True)
        out.write('\n')
    print(f'Private lookup Regtest passed. Report saved to {output}')


if __name__ == '__main__':
    main()

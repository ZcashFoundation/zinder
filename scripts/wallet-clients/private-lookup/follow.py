"""Verify live Testnet publications with a network-isolated wallet."""
from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
import os
from pathlib import Path
import secrets
import signal
import subprocess
import sys
import time

from regtest import HERE, RUNTIME, SCRATCH, require, run, sha, tx_digest, watch_input

VECTORS = HERE / 'testnet-live-vectors.json'
CHECKPOINT = SCRATCH / 'private-lookup-testnet-live' / 'publisher.sqlite'
# The publisher checks the Testnet tip this often.
POLL = 15
INTERRUPTED = ('anchor_conflict', 'unavailable')


class PublicationInterrupted(RuntimeError):
    """The wallet met a documented outage or conflict instead of its publication."""


def audit(name, result, failure=None):
    """Fail on a missing report, an ordinary or identifying attempt, or a failed probe."""
    calls = result.get('attempts') if isinstance(result, dict) else None
    require(isinstance(calls, dict), f'{name}: missing wallet attempt report')
    require(not calls['grpc'] and not calls['refused'], f'{name}: unexpected wallet transport')
    if failure is not None:
        raise RuntimeError(f'{name}: wallet probe failed') from failure


def check_wallet(name, watch, result, target, status):
    require((result['height'], result['hash']) == (target['height'], target['hash']),
            f'{name}: incorrect wallet anchor')
    wallet, calls = result['wallet'], result['attempts']
    require(calls['pir_get'] > 0, f'{name}: missing private request')
    if status == 'complete' and wallet['status'] in INTERRUPTED:
        require('state' not in wallet and 'display' not in wallet, f'{name}: returned a stale ledger')
        raise PublicationInterrupted(f"{name}: {wallet['status']}")
    require(wallet['status'] == status, f"{name}: expected {status}, got {wallet['status']}")
    if status != 'complete':
        require('state' not in wallet and 'display' not in wallet and not calls['display_queries'],
                f'{name}: incomplete history exposed a balance or queried display')
        return
    require(wallet['covered_through'] == target['height'] and wallet['unresolved'] == 0,
            f'{name}: incomplete Testnet coverage')
    state = wallet['state']
    events = [e for e in watch['events'] if e['height'] <= target['height']]
    # Later Testnet activity can change the balance after the last known event.
    cutoff = min(watch['events'][-1]['height'], target['height'])
    rows = [(r['height'], r['tx'], sign * r['value'])
            for kind, sign in (('received', 1), ('spent', -1))
            for r in state[kind] if r['height'] <= cutoff]
    expected_rows = [(e['height'], tx_digest(e['txid']), e['received']) for e in events]
    require(sorted(rows) == sorted(expected_rows), f'{name}: incorrect ledger through {cutoff}')
    received, spent, unspent = (sum(r['value'] for r in state[k]) for k in ('received', 'spent', 'unspent'))
    require(received - spent == unspent == state['balance'], f'{name}: inconsistent balance')
    expected = watch['display'] if len(events) == len(watch['events']) else watch['prefix']
    display = wallet['display']
    if expected is None:
        require(display == {'result': 'absent_in_shard'} and calls['display_queries'] == 1,
                f'{name}: expected history without a representable display record')
    else:
        selected = events[-1]
        require(display['result'] == 'found' and display['tx'] == tx_digest(selected['txid'])
                and display['height'] == selected['height'] and display['missing'] == 'absent_in_shard'
                and all(display[k] == v for k, v in expected.items()) and calls['display_queries'] == 2,
                f'{name}: incorrect Testnet transaction display')


class LiveTestnet:
    def __init__(self, binaries, directory):
        self.binary = binaries / 'zinder-pir-testnet'
        self.probe = binaries / 'zinder-private-wallet-regtest'
        self.directory = directory
        self.scan = directory / 'wallet.pb'
        self.socket = directory / 'pir'
        self.socket.mkdir()
        self.owner = 'io.zinder.private-lookup=testnet-' + secrets.token_hex(6)
        self.watches = json.loads(VECTORS.read_text())
        self.process = None
        self.previous = None
        self.report = dict(schema_version=1, network='zcash-testnet', runtime=RUNTIME,
                           vectors_sha256=sha(VECTORS.read_bytes()), publisher_sha256=sha(self.binary.read_bytes()),
                           probe_sha256=sha(self.probe.read_bytes()), cargo_lock_sha256=sha((HERE / 'Cargo.lock').read_bytes()),
                           publications=[], superseded=[], failures={})

    def start(self, bootstrap_through=None):
        self.log = self.directory / 'publications.jsonl'
        command = [self.binary, 'publish', '--state', CHECKPOINT, '--socket', 'lookup.sock']
        if bootstrap_through is not None:
            command.extend(['--bootstrap-through', str(bootstrap_through)])
        (self.socket / 'lookup.sock').unlink(missing_ok=True)
        with self.log.open('w') as stream:
            self.process = subprocess.Popen(command, cwd=self.socket, stdout=stream,
                                            env=dict(os.environ, RAYON_NUM_THREADS='6'))
        first = self.publication(None, time.monotonic() + 900)
        require(bootstrap_through is not None or first['checkpoint'] is not None,
                'publisher restarted without its committed checkpoint')
        return first

    def stop(self, sig=signal.SIGTERM):
        process = self.process
        if process is None:
            return
        if process.poll() is None:
            process.send_signal(sig)
        # send_signal polls again and skips the signal if it reaps the child.
        signalled = process.returncode is None
        try:
            code = process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            self.process = None
            raise
        self.process = None
        require(signalled, f'Testnet publisher exited with status {code} before it was stopped')
        require(code == (-sig if sig == signal.SIGKILL else 0), 'unexpected publisher exit')

    def request(self, action, data, *mounts):
        return json.loads(run('docker', 'run', '--pull=missing', '--rm', '-i', '--label', self.owner,
                              '--network', 'none', '--user', f'{os.getuid()}:{os.getgid()}', '--cap-drop=ALL',
                              '--read-only', '--tmpfs', '/tmp:rw,noexec,nosuid,size=400m', '-e', 'RAYON_NUM_THREADS=2',
                              '-v', f'{self.probe}:/probe:ro', '-v', f'{self.socket}:/pir:ro', *mounts,
                              '--entrypoint', '/probe', RUNTIME, action, data=json.dumps(data)))

    def rotated(self, generation):
        current = self.request('status-live', None)
        return current['state'] == 'updating' or (
            current['state'] == 'ready' and current['publication']['generation'] > generation)

    def publication(self, after, deadline):
        while time.monotonic() < deadline:
            require(self.process.poll() is None, 'Testnet publisher exited')
            lines = self.log.read_text().splitlines(keepends=True)
            if lines and lines[-1].endswith('\n'):
                info = json.loads(lines[-1])
                if after is None or info['publication']['height'] > after:
                    verified = self.request('verify-live', self.previous)
                    if verified['state'] == 'interrupted':
                        require(self.rotated(info['publication']['generation']),
                                'verification interrupted without a new publication')
                    elif verified['state'] == 'ready' and verified['publication'] == info['publication']:
                        self.previous = verified['maps']
                        return dict(info, maps=self.previous)
            time.sleep(1)
        raise TimeoutError('no confirmed Testnet publication within 15 minutes')

    def replaced(self, published):
        """Wait up to two publisher polls for a successor that rebuilt the published tip."""
        deadline = time.monotonic() + 2 * POLL
        while True:
            for line in self.log.read_text().splitlines(keepends=True):
                successor = json.loads(line)['publication'] if line.endswith('\n') else None
                # Only a successor that rebuilt the published height explains another hash.
                if (successor and successor['generation'] > published['generation']
                        and successor['read_from'] is not None
                        and successor['read_from'] <= published['height'] <= successor['height']):
                    return successor
            if time.monotonic() >= deadline:
                return None
            require(self.process.poll() is None, 'Testnet publisher exited')
            time.sleep(1)

    def advance_scan(self, height):
        scan = json.loads(run(self.binary, 'scan', '--output', self.scan, '--through', str(height), timeout=180))
        require(scan['height'] == height and scan['blocks'] == height - scan['common']
                and scan['reads']['GetTransaction'] == 0, 'incorrect wallet scan')
        return scan

    def attempt(self, name, target):
        """Run one wallet case, keeping the redacted counts a failed probe reports."""
        watch = self.watches[name]
        wallet = self.directory / name
        wallet.mkdir(exist_ok=True)
        ids = [e['txid'] for e in watch['events'] if e['height'] <= target['height']]
        data = watch_input(watch['script'], ids, display_txid=ids[-1])
        try:
            return self.request('sync-live', data, '-v', f'{wallet}:/wallet',
                                '-v', f'{self.scan}:/wallet.pb:ro'), None
        except subprocess.CalledProcessError as failed:
            try:
                return json.loads(failed.stdout), failed
            except (TypeError, ValueError):
                return None, failed

    def sync(self, name, target, status='complete'):
        result, failure = self.attempt(name, target)
        audit(name, result, failure)
        check_wallet(name, self.watches[name], result, target, status)
        return result

    def verify(self, phase, names, after=None, *, first=None):
        deadline = time.monotonic() + 900
        while True:
            info = first or self.publication(after, deadline)
            first = None
            published = info['publication']
            scan = self.advance_scan(published['height'])
            if published['hash'] != scan['hash']:
                successor = self.replaced(published)
                require(successor is not None, 'wallet and publisher saw different Testnet branches')
                self.report['superseded'].append(dict(info, phase=phase, scan=scan, successor=successor))
                # A later, shorter generation cannot settle the disputed height.
                after = published['height'] - 1
                continue
            with ThreadPoolExecutor(max_workers=3) as pool:
                outcomes = dict(zip(names, pool.map(lambda name: self.attempt(name, scan), names), strict=True))
            # Audit every case before a new publication can excuse any of them.
            interrupted = []
            for name, (result, failure) in outcomes.items():
                audit(name, result, failure)
                try:
                    check_wallet(name, self.watches[name], result, scan, 'complete')
                except PublicationInterrupted:
                    interrupted.append(name)
            if not interrupted:
                cases = {name: result for name, (result, _) in outcomes.items()}
                break
            require(self.rotated(published['generation']), 'wallet interrupted without a new publication')
            self.report['superseded'].append(dict(info, phase=phase, scan=scan, cases={
                name: dict(status=result['wallet']['status'], attempts=result['attempts'])
                for name, (result, _) in outcomes.items()}))
        if info['restored']:
            require(published['read_from'] is None and info['reads']['GetTransaction'] == 0
                    and all(published[k]['loaded'] == len(info['maps'][k]) and published[k]['built'] == 0
                            for k in ('history', 'display')), 'saved publication was rebuilt')
        self.report['publications'].append(dict(info, phase=phase, scan=scan, cases=cases))
        print(f"{phase} | height {scan['height']} | {scan['blocks']} new wallet blocks", file=sys.stderr)
        return scan

    def exercise(self, updates):
        CHECKPOINT.parent.mkdir(exist_ok=True)
        # A real receipt and its spend straddle the held publication.
        height = self.watches['spent']['events'][-1]['height']
        first = self.start(bootstrap_through=height - 1)
        checkpoint = first['checkpoint']
        self.report['resumed_from_checkpoint'] = checkpoint is not None and checkpoint >= height
        if not self.report['resumed_from_checkpoint']:
            require(first['publication']['height'] == height - 1, 'publisher skipped the one-block gap')
            self.verify('before_spend', ['spent'], first=first)
            ahead = self.advance_scan(height)
            require(ahead['blocks'] == 1, 'expected exactly the spending block')
            self.report['failures']['behind'] = self.sync('spent', ahead, 'behind')
            self.stop()
            first = self.start()
        self.verify('caught_up', self.watches, first=first)
        self.stop(signal.SIGKILL)
        last = self.report['publications'][-1]
        self.report['failures']['outage'] = self.sync('received', last['scan'], 'unavailable')
        target = self.verify('restarted', ['spent', 'received'], first=self.start())
        for _ in range(updates):
            target = self.verify('advance', ['spent', 'received'], after=target['height'])
        return self.report


def follow(binaries, directory: Path, updates):
    runner = LiveTestnet(binaries, directory)
    try:
        report = runner.exercise(updates)
        runner.stop()
        return report
    except BaseException:
        # Reap the publisher without letting its exit status replace the original failure.
        with contextlib.suppress(RuntimeError, subprocess.TimeoutExpired):
            runner.stop()
        raise
    finally:
        ids = run('docker', 'ps', '-aq', '--filter', 'label=' + runner.owner)
        if ids:
            run('docker', 'rm', '-f', *ids.splitlines())

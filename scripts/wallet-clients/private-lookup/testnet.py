#!/usr/bin/env python3
"""Check private wallet recovery on public Testnet, using a fixed sample or live blocks."""
import argparse
import json
import os
from pathlib import Path
import secrets
import signal
import sys
import tempfile
import time

from regtest import HERE, RUNTIME, SCRATCH, build, require, run, sha, watch_input
from follow import follow

VECTORS = HERE / 'testnet-vectors.json'
CACHE = SCRATCH / 'private-lookup-testnet'


def verify_capture(path, digests):
    for name, digest in digests.items():
        require(sha((path / name).read_bytes()) == digest, f'unexpected Testnet data in {name}')
    metadata = json.loads((path / 'capture.json').read_text())
    require(metadata['first'] == 1_834_507 and metadata['height'] == 1_844_506
            and metadata['blocks'] == 10_000 and metadata['mixed'] == 307
            and metadata['previous_transactions'] == 36, 'wrong Testnet capture')
    return metadata


def capture(binaries, digests, offline):
    if CACHE.exists():
        return dict(verify_capture(CACHE, digests), cached=True)
    require(not offline, 'no verified Testnet capture yet, run once without --offline')
    print('Reading the fixed Testnet range and public funding transactions', file=sys.stderr)
    with tempfile.TemporaryDirectory(dir=SCRATCH) as path:
        sample = Path(path) / 'capture'
        run(binaries / 'capture-testnet', sample, timeout=450)
        metadata = verify_capture(sample, digests)
        sample.rename(CACHE)
    return dict(metadata, cached=False)


def verify_result(case, expected, result, tip, *, reopened=False):
    wallet, attempts = result['wallet'], result['attempts']
    require(result['height'] == tip['height'] and result['hash'] == tip['hash'],
            f'{case}: wallet anchor mismatch')
    require(not attempts['grpc'] and not attempts['refused'] and attempts['pir_get'] > 0,
            f'{case}: unexpected wallet transport')
    if reopened:
        require(attempts['history_queries'] == 0, f'{case}: rescanned history after reopening')
    else:
        require(attempts['history_queries'] > 0, f'{case}: skipped private history recovery')
    require(wallet['unresolved'] == expected['unresolved'], f'{case}: unexpected unresolved inputs')
    if expected['unresolved']:
        require(wallet['status'] == 'unresolved' and 'state' not in wallet and 'display' not in wallet
                and not attempts['display_queries'], f'{case}: presented incomplete history')
        return
    require(wallet['status'] == 'complete' and wallet['covered_through'] == tip['height'],
            f'{case}: incomplete Testnet coverage')
    state = wallet['state']
    digest = sha(json.dumps(state, sort_keys=True, separators=(',', ':')).encode())
    require(digest == expected['ledger_sha256'] and state['balance'] == expected['balance']
            and len(state['received']) == expected['receipts'] and len(state['spent']) == expected['spends'],
            f'{case}: recovered ledger differs from public Testnet history')
    display = expected['display']
    queries = 0 if display['result'] == 'outside_history' else 2
    require(wallet['display'] == display and attempts['display_queries'] == queries,
            f'{case}: unexpected display result or query count')


def replay(binaries, directory, vectors, tip, offline):
    binary = binaries / 'zinder-private-wallet-regtest'
    owner = 'io.zinder.private-lookup=testnet-' + secrets.token_hex(6)
    docker = ['docker', 'run', '--pull=never' if offline else '--pull=missing',
              '--label', owner, '--user', f'{os.getuid()}:{os.getgid()}', '--cap-drop=ALL',
              '--read-only', '--tmpfs', '/tmp:rw,noexec,nosuid,size=400m', '-e', 'RAYON_NUM_THREADS=6',
              '-v', f'{binary}:/probe:ro', '--entrypoint', '/probe']
    report = dict(schema_version=1, network='zcash-testnet', capture=tip, runtime=RUNTIME,
                  vectors_sha256=sha(VECTORS.read_bytes()), input_sha256=vectors['sha256'],
                  probe_sha256=sha(binary.read_bytes()), cargo_lock_sha256=sha((HERE / 'Cargo.lock').read_bytes()),
                  cases={})
    try:
        # Only the publisher can read the transparent blocks and transaction bodies.
        container = run(*docker, '-d', '--network', 'none', '-v', f'{CACHE}/publisher:/capture:ro',
                        RUNTIME, 'publish-testnet')
        deadline = time.monotonic() + 90
        while not run('docker', 'logs', container):
            require(run('docker', 'inspect', '-f', '{{.State.Running}}', container) == 'true'
                    and time.monotonic() < deadline, 'Testnet publisher failed to start')
            time.sleep(0.25)
        verified = json.loads(run('docker', 'exec', '-i', container, '/probe', 'verify-testnet', data='null'))
        published = verified['publication']
        require(verified['state'] == 'ready' and published['hash'] == tip['hash']
                and published['height'] == tip['height'] and published['read_from'] == tip['first']
                and published['records'] == 10_311, 'incorrect Testnet publication')
        report['publication'] = dict(published, maps=verified['maps'])

        def sync(name, expected, network, *, display_txid=None):
            wallet = directory / name
            wallet.mkdir(exist_ok=True)
            data = watch_input(expected['script'], expected['txids'], display_txid=display_txid)
            return json.loads(run(*docker, '--rm', '-i', '--network', network, '-v', f'{wallet}:/wallet',
                                  '-v', f'{CACHE}/wallet.pb:/wallet.pb:ro', RUNTIME, 'sync-testnet',
                                  data=json.dumps(data)))

        for name, expected in vectors['cases'].items():
            result = sync(name, expected, 'container:' + container)
            verify_result(name, expected, result, tip)
            report['cases'][name] = result
            print(f"{name} | {result['wallet']['status']} | height {result['height']}", file=sys.stderr)

        name = 'multi_input_orchard'
        expected = vectors['cases'][name]
        selected = expected['selected']
        reopened = sync(name, expected, 'container:' + container, display_txid=selected['txid'])
        verify_result('reopened', dict(expected, display=selected['display']), reopened, tip, reopened=True)
        report['cases']['reopened'] = reopened

        name = 'sapling_receipt'
        expected = vectors['cases'][name]
        other = sync(name, expected, 'container:' + container, display_txid=selected['txid'])
        verify_result('outside_history', dict(expected, display={'result': 'outside_history'}),
                      other, tip, reopened=True)
        report['cases']['outside_history'] = other
        run('docker', 'rm', '-f', container)
        outage = sync(name, expected, 'none')
        require(outage['wallet'] == {'status': 'unavailable'} and not outage['attempts']['grpc']
                and not outage['attempts']['refused'] and outage['attempts']['pir_get'] > 0,
                'stopped publisher exposed a cached balance or triggered ordinary RPC')
        report['cases']['unavailable'] = outage
        return report
    finally:
        ids = run('docker', 'ps', '-aq', '--filter', 'label=' + owner)
        if ids:
            run('docker', 'rm', '-f', *ids.splitlines())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--follow', type=int, metavar='UPDATES',
                      help='follow Testnet until this many new tips have been verified after restart')
    mode.add_argument('--offline', action='store_true', help='require cached blocks, build dependencies, and runtime image')
    parser.add_argument('--output', type=Path, help='write a new JSON report here')
    args = parser.parse_args()
    if args.follow is not None and args.follow < 1:
        parser.error('--follow needs a positive update count')
    os.umask(0o077)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit('interrupted'))
    SCRATCH.mkdir(exist_ok=True)
    output = args.output or SCRATCH / f'private-lookup-testnet-{secrets.token_hex(6)}.json'
    if output.exists() or not output.parent.is_dir():
        parser.error('choose a new report file in an existing directory')
    if args.offline:
        os.environ['CARGO_NET_OFFLINE'] = 'true'
    binaries = build(service='zinder-pir-testnet' if args.follow else 'capture-testnet')
    with tempfile.TemporaryDirectory(dir=SCRATCH) as path:
        if args.follow:
            result = follow(binaries, Path(path), args.follow)
        else:
            vectors = json.loads(VECTORS.read_text())
            metadata = capture(binaries, vectors['sha256'], args.offline)
            result = replay(binaries, Path(path), vectors, metadata, args.offline)
    with output.open('x') as out:
        json.dump(result, out, sort_keys=True, indent=2)
        out.write('\n')
    print(f'Private lookup Testnet passed. Report saved to {output}')


if __name__ == '__main__':
    main()

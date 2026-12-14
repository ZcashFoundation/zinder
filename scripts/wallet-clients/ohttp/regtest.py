#!/usr/bin/env python3
"""Check the external OHTTP route against an isolated, freshly mined Regtest chain."""

import argparse
import json
from pathlib import Path
import sys
import tempfile

import blocks
import conflict
import deadlines
import fleet
import load
import privacy
import probe
import transactions
import transport


def check_route(readers, binaries, signer, result):
    with transport.Route(readers, binaries) as route:
        result['gateway'] = dict(empty_store=True, connection_pool=route.pool,
                                 hedge_delay_ms=transport.HEDGE_MS, replay_wait_ms=transport.WAIT_MS,
                                 replay_wait_replicas=transport.WAIT_REPLICAS)
        result['calls'] = route.calls
        result['stage'] = 'blocks'
        result['blocks'] = blocks.check_blocks(readers, route.call)
        result['stage'] = 'listener_privacy'
        result['listener_privacy'] = privacy.check_listener_privacy(readers, route)
        result['stage'] = 'deadlines'
        result['deadlines'] = deadlines.check_deadlines(readers, route)
        result['stage'] = 'transactions'
        result['transactions'], mined = transactions.check_transactions(readers, route, signer)
        result['stage'] = 'conflict'
        result['conflict'] = conflict.check_conflict(readers, route, signer)
        result['stage'] = 'relay_stop'
        result['relay_stop'] = route.stop_control()
        result['stage'] = 'ingress'
        result['relay_headers'] = route.ingress()
        result['stage'] = 'teardown'
    return mined


def check_wave(wave):
    clients = wave['attempted']
    probe.require(wave['successes'] == clients and not wave['violations'],
                  'a load wave failed a response or counter check')
    probe.require(wave['concurrency']['reached_target'], 'a load wave missed its concurrency target')
    gateway = wave['gateway']
    probe.require(gateway['requests'].get('success') == clients, 'missing gateway responses')
    method = 'SendTransaction' if wave['kind'] == 'send' else 'GetBlockRange'
    upstream = gateway['upstream_calls'].get(method, 0)
    completed = sum(reader['requests'].get(f'{method}/ok', 0) for reader in wave['readers'])
    if wave['kind'] == 'send':
        probe.require(gateway['replay_write_waits'].get('ok') == upstream == completed == clients,
                      'expected one replay wait and one reader call per send')
    else:
        # Overlapping ranges can share upstream requests and split into smaller gaps.
        probe.require(upstream and completed, 'range wave has no upstream observations')
        probe.require(gateway['block_cache_hits'] + gateway['block_cache_misses'] == clients * wave['blocks'],
                      'gateway did not account for all requested blocks')


def check_load(readers, binaries, mined, result):
    result['stage'] = 'load'
    waves = result['load'] = []
    for clients in load.WAVE_CLIENTS:
        for kind in ('send', 'range'):
            for pool in (False, True):
                with transport.Route(readers, binaries, pool=pool) as route:
                    if kind == 'send':
                        wave = load.send_wave(route, clients, mined)
                    else:
                        wave = load.range_wave(route, clients, first_height=1, blocks=1000)
                    wave['connection_pool'] = pool
                    waves.append(wave)
                    if not wave['errors']:
                        wave['relay_headers'] = route.ingress(expected=clients)
    for wave in waves:
        check_wave(wave)
    result['stage'] = 'teardown'


def run(result, *, include_load):
    binaries = probe.build()
    result['stage'] = 'signers'
    signer = transactions.build_signers()
    result['stage'] = 'readers'
    with tempfile.TemporaryDirectory(dir=probe.SCRATCH) as scratch:
        with fleet.Fleet(Path(scratch) / 'fleet', tip=1152) as readers:
            result['fleet'] = readers.receipt
            result['stage'] = 'gateway'
            mined = check_route(readers, binaries, signer, result)
            if include_load:
                check_load(readers, binaries, mined, result)
    result['stage'] = 'complete'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--load', action='store_true',
                        help='also compare pooled and unpooled waves of 32 and 128 ranges and duplicate sends')
    parser.add_argument('--output', type=Path, required=True, help='new file for the redacted JSON result')
    args = parser.parse_args(argv)
    try:
        output = args.output.open('x', encoding='utf-8')
    except OSError:
        parser.error('choose a new output file in a writable directory')
    result = dict(stage='build', outcome='failed', network='regtest',
                  gateway_revision=probe.REVISION, relay='simulator')
    with output:
        try:
            run(result, include_load=args.load)
            result['outcome'] = 'passed'
        except Exception as error:
            if isinstance(error, fleet.MiningFailed):
                reason = f'miner exit status {error.returncode}'
            else:
                reason = str(error) if isinstance(error, probe.CheckFailed) else type(error).__name__
            print(f"OHTTP check failed during {result['stage']} ({reason})", file=sys.stderr)
            return 1
        finally:
            json.dump(result, output, indent=2)
            output.write('\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())

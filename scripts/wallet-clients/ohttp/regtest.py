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
        result['transactions'] = transactions.check_transactions(readers, route, signer)
        result['stage'] = 'conflict'
        result['conflict'] = conflict.check_conflict(readers, route, signer)
        result['stage'] = 'relay_stop'
        result['relay_stop'] = route.stop_control()
        result['stage'] = 'ingress'
        result['relay_headers'] = route.ingress()
        result['stage'] = 'teardown'


def run(result):
    binaries = probe.build()
    result['stage'] = 'signers'
    signer = transactions.build_signers()
    result['stage'] = 'readers'
    with tempfile.TemporaryDirectory(dir=probe.SCRATCH) as scratch:
        with fleet.Fleet(Path(scratch) / 'fleet', tip=1152) as readers:
            result['fleet'] = readers.receipt
            result['stage'] = 'gateway'
            check_route(readers, binaries, signer, result)
    result['stage'] = 'complete'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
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
            run(result)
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

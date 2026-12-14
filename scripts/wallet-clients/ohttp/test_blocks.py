#!/usr/bin/env python3
"""Synthetic checks for blocks.py: no node, gateway, relay, or Zinder runs.

A fake node and fake gateway and readers serve one synthetic chain from
memory. Each failure test corrupts the served bytes or the node facts and
expects check_blocks to refuse. The direct transport tests use a loopback
gRPC server.
"""
from concurrent import futures
import hashlib
import json
import re
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import grpc

sys.path.insert(0, str(Path(__file__).resolve().parent))
import blocks  # noqa: E402

ACTIVATION = 6
GENESIS_TIME = 1_700_000_000


class Chain:
    """A synthetic chain whose node facts and compact blocks agree."""

    def __init__(self, tip=1_000, ironwood_per_block=1, ironwood_from=ACTIVATION):
        self.tip = tip
        self.hashes = {h: hashlib.sha256(b'block %d' % h).digest() for h in range(tip + 1)}
        self.counts = {h: (int(h == 1), 2 if 2 <= h < ACTIVATION else 0,
                           ironwood_per_block if h >= ironwood_from else 0)
                       for h in range(1, tip + 1)}
        self.sizes = {0: (0, 0, 0)}
        for h in range(1, tip + 1):
            self.sizes[h] = tuple(a + b for a, b in zip(self.sizes[h - 1], self.counts[h]))
        completed = [h for h in range(1, tip + 1) if self.sizes[h][2] >= blocks.SUBTREE_LEAVES]
        self.completing = completed[0] if completed else None
        self.root = hashlib.sha256(b'ironwood subtree 0').digest()

    def compact(self, h):
        sapling, orchard, ironwood = self.counts[h]
        tx = dict(index=0, txid=hashlib.sha256(b'tx %d' % h).digest(),
                  outputs=[{}] * sapling, actions=[{}] * orchard, ironwoodActions=[{}] * ironwood)
        size = self.sizes[h]
        return blocks.encode('CompactBlock', height=h, hash=self.hashes[h],
                             prevHash=self.hashes[h - 1], time=GENESIS_TIME + h, vtx=[tx],
                             chainMetadata=dict(saplingCommitmentTreeSize=size[0],
                                                orchardCommitmentTreeSize=size[1],
                                                ironwoodCommitmentTreeSize=size[2]))

    def subtree_frames(self):
        if self.completing is None:
            return []
        return [blocks.encode('SubtreeRoot', rootHash=self.root,
                              completingBlockHash=self.hashes[self.completing][::-1],
                              completingBlockHeight=self.completing)]


class Fleet:
    """The fake node RPC plus the reader addresses check_blocks reads."""

    readers = ('127.0.0.1:19067', '127.0.0.2:19067')

    def __init__(self, chain):
        self.chain = chain
        self.tip = chain.tip
        self.node_subtrees = None
        self.activation = ACTIVATION
        self.tip_hashes = []

    def rpc(self, method, params):
        chain = self.chain
        if method == 'getblockcount':
            return chain.tip
        if method == 'getbestblockhash':
            tip_hash = self.tip_hashes.pop(0) if self.tip_hashes else chain.hashes[chain.tip]
            return tip_hash[::-1].hex()
        if method == 'getblock':
            h = int(params[0])
            block = dict(height=h, hash=chain.hashes[h][::-1].hex(), time=GENESIS_TIME + h,
                         trees={pool: dict(size=size) for pool, size
                                in zip(('sapling', 'orchard', 'ironwood'), chain.sizes[h]) if size})
            if h:
                block['previousblockhash'] = chain.hashes[h - 1][::-1].hex()
            return block
        if method == 'getblockchaininfo':
            return dict(upgrades={'c8e71055': dict(activationheight=1),
                                  blocks.IRONWOOD_BRANCH: dict(activationheight=self.activation)})
        if method == 'z_getsubtreesbyindex':
            if params != ['ironwood', 0, 1]:
                raise ValueError('unexpected subtree request')
            if self.node_subtrees is not None:
                subtrees = self.node_subtrees
            elif chain.completing is None:
                subtrees = []
            else:
                subtrees = [dict(root=chain.root.hex(), end_height=chain.completing)]
            return dict(pool='ironwood', start_index=0, subtrees=subtrees)
        raise ValueError(method)


class Backend:
    """Serves the gateway and both readers, with optional per-source corruption."""

    def __init__(self, chain):
        self.chain = chain
        self.mutations = []
        self.status = {}
        self.calls = []

    def serve(self, source, method, body, expected):
        self.calls.append((source, method))
        chain = self.chain
        status, frames = blocks.OK, []
        if method == 'GetLatestBlock':
            frames = [blocks.encode('BlockID', height=chain.tip, hash=chain.hashes[chain.tip])]
        elif method == 'GetBlock':
            frames = [chain.compact(blocks.decode('BlockID', body).height)]
        elif method == 'GetBlockRange':
            request = blocks.decode('BlockRange', body)
            start, end = request.start.height, request.end.height
            if request.poolTypes:
                status = blocks.INVALID_ARGUMENT
            elif source == 'gateway' and end - start + 1 > blocks.GATEWAY_MAX_SPAN:
                status = blocks.INVALID_ARGUMENT
            elif end > chain.tip:
                status = 11
            else:
                frames = [chain.compact(h) for h in range(start, end + 1)]
        elif method == 'GetSubtreeRoots':
            request = blocks.decode('GetSubtreeRootsArg', body)
            if request.shieldedProtocol > 2:
                status = blocks.INVALID_ARGUMENT
            elif request.shieldedProtocol == blocks.IRONWOOD_PROTOCOL and request.maxEntries == 1:
                frames = chain.subtree_frames()
        status = self.status.get((source, method), status)
        for mutate in self.mutations:
            frames = mutate(source, method, frames)
        if status != expected:
            raise blocks.CheckFailed(f'{source} {method} ended with status {status}')
        return frames if status == blocks.OK else []

    def call(self, method, body=b'', *, timeout='-', expected=0):
        return self.serve('gateway', method, body, expected)

    def direct(self, reader, method, body, *, expected=0, timeout=30.0):
        return self.serve(reader, method, body, expected)


def replace_field(frame, message_name, **fields):
    parsed = blocks.decode(message_name, frame)
    for name, replacement in fields.items():
        setattr(parsed, name, replacement)
    return parsed.SerializeToString(deterministic=True)


def flipped(hashed):
    return bytes([hashed[0] ^ 1]) + hashed[1:]


class CheckBlocksTests(unittest.TestCase):
    def run_check(self, chain=None, configure=None):
        chain = chain or Chain()
        fleet, backend = Fleet(chain), Backend(chain)
        if configure:
            configure(fleet, backend)
        with patch.object(blocks, 'direct', backend.direct):
            return blocks.check_blocks(fleet, backend.call), backend

    def refused(self, reason, chain=None, configure=None):
        with self.assertRaises(blocks.CheckFailed) as caught:
            self.run_check(chain, configure)
        self.assertIn(reason, str(caught.exception))

    def test_matching_sources_pass_with_an_empty_subtree_and_a_redacted_result(self):
        outcome, backend = self.run_check()
        self.assertEqual(outcome['block_range'], dict(start=1, end=1_000, blocks=1_000,
                                                      message_bytes=outcome['block_range']['message_bytes']))
        self.assertEqual(outcome['ironwood']['activation_height'], ACTIVATION)
        self.assertEqual(outcome['ironwood']['actions_at_activation'], 1)
        self.assertEqual(outcome['ironwood_subtrees'], dict(outcome='empty', roots=0, tree_size_at_tip=995))
        self.assertEqual(outcome['rejections']['over_span'], dict(span=10_001, status=3, sources=1))
        self.assertEqual(outcome['rejections']['undefined_protocol']['protocol'], 3)
        self.assertEqual(backend.calls[0], ('gateway', 'GetLatestBlock'))
        self.assertEqual({source for source, _ in backend.calls}, {'gateway', *Fleet.readers})
        dumped = json.dumps(outcome)
        self.assertIsNone(re.search('[0-9a-f]{64}', dumped))
        self.assertFalse(any(reader.split(':')[0] in dumped for reader in Fleet.readers))

    def test_positive_subtree_root_matches_the_node_in_rpc_byte_order(self):
        outcome, _ = self.run_check(Chain(ironwood_per_block=100))
        self.assertEqual(outcome['ironwood_subtrees']['outcome'], 'positive')
        self.assertEqual(outcome['ironwood_subtrees']['completing_height'], 661)

    def test_completing_hash_in_internal_byte_order_fails(self):
        chain = Chain(ironwood_per_block=100)

        def internal_order(source, method, frames):
            if method != 'GetSubtreeRoots':
                return frames
            return [replace_field(frame, 'SubtreeRoot',
                                  completingBlockHash=chain.hashes[chain.completing]) for frame in frames]
        self.refused('RPC byte order', chain, lambda _, b: b.mutations.append(internal_order))

    def test_identically_altered_root_from_every_source_fails(self):
        def altered(source, method, frames):
            if method != 'GetSubtreeRoots':
                return frames
            return [replace_field(frame, 'SubtreeRoot',
                                  rootHash=flipped(blocks.decode('SubtreeRoot', frame).rootHash))
                    for frame in frames]
        self.refused('subtree root differs from the node', Chain(ironwood_per_block=100),
                     lambda _, b: b.mutations.append(altered))

    def test_empty_stream_fails_when_the_node_has_a_root(self):
        def emptied(source, method, frames):
            return [] if method == 'GetSubtreeRoots' else frames
        self.refused('omitted the node Ironwood subtree root', Chain(ironwood_per_block=100),
                     lambda _, b: b.mutations.append(emptied))

    def test_served_root_fails_when_the_node_has_none(self):
        def node_empty(fleet, _):
            fleet.node_subtrees = []
        self.refused('no root for a completed subtree', Chain(ironwood_per_block=100), node_empty)

    def test_fake_positive_root_fails_below_a_completed_subtree(self):
        chain = Chain()

        def invented(fleet, backend):
            fleet.node_subtrees = [dict(root=chain.root.hex(), end_height=900)]
            backend.mutations.append(lambda s, m, frames: [blocks.encode(
                'SubtreeRoot', rootHash=chain.root, completingBlockHash=chain.hashes[900][::-1],
                completingBlockHeight=900)] if m == 'GetSubtreeRoots' else frames)
        self.refused('does not complete where the tree reaches', chain, invented)

    def test_matching_corruption_of_both_relayed_hashes_fails(self):
        chain = Chain()
        wrong = flipped(chain.hashes[chain.tip])

        def both(source, method, frames):
            if method == 'GetLatestBlock':
                return [replace_field(frame, 'BlockID', hash=wrong) for frame in frames]
            if method == 'GetBlock':
                return [replace_field(frame, 'CompactBlock', hash=wrong) for frame in frames]
            return frames
        self.refused('GetLatestBlock hash differs from the node tip hash', chain,
                     lambda _, b: b.mutations.append(both))

    def test_corrupted_tip_block_hash_fails(self):
        chain = Chain()

        def tip_block(source, method, frames):
            if method != 'GetBlock':
                return frames
            return [replace_field(frame, 'CompactBlock', hash=flipped(chain.hashes[chain.tip]))
                    for frame in frames]
        self.refused('GetBlock hash differs', chain, lambda _, b: b.mutations.append(tip_block))

    def test_one_divergent_reader_fails(self):
        def reader_two(source, method, frames):
            if source != Fleet.readers[1] or method != 'GetBlockRange':
                return frames
            return frames[:-1] + [replace_field(frames[-1], 'CompactBlock', time=1)]
        self.refused('reader 2 and the gateway sent different GetBlockRange bytes',
                     configure=lambda _, b: b.mutations.append(reader_two))

    def test_missing_range_frame_fails(self):
        def missing(source, method, frames):
            return frames[:499] + frames[500:] if method == 'GetBlockRange' else frames
        self.refused('did not send every height', configure=lambda _, b: b.mutations.append(missing))

    def test_reordered_range_frames_fail(self):
        def reordered(source, method, frames):
            if method != 'GetBlockRange':
                return frames
            return frames[:10] + [frames[11], frames[10]] + frames[12:]
        self.refused('missing or reordered height', configure=lambda _, b: b.mutations.append(reordered))

    def test_range_tree_size_that_disagrees_with_the_node_fails(self):
        def sizes(source, method, frames):
            if method != 'GetBlockRange':
                return frames
            changed = blocks.decode('CompactBlock', frames[ACTIVATION - 1])
            changed.chainMetadata.ironwoodCommitmentTreeSize += 1
            return frames[:ACTIVATION - 1] + [changed.SerializeToString()] + frames[ACTIVATION:]
        self.refused('range tree sizes differ', configure=lambda _, b: b.mutations.append(sizes))

    def test_dropped_ironwood_action_fails_against_tree_growth(self):
        def dropped(source, method, frames):
            if method != 'GetBlockRange':
                return frames
            changed = blocks.decode('CompactBlock', frames[ACTIVATION])
            del changed.vtx[0].ironwoodActions[0]
            return frames[:ACTIVATION] + [changed.SerializeToString()] + frames[ACTIVATION + 1:]
        self.refused('differ from the node tree growth', configure=lambda _, b: b.mutations.append(dropped))

    def test_activation_without_ironwood_actions_fails(self):
        self.refused('activation block has no Ironwood actions', Chain(ironwood_from=ACTIVATION + 1))

    def test_range_that_does_not_cross_activation_fails(self):
        def late(fleet, _):
            fleet.activation = 1_000
        self.refused('does not cross Ironwood activation', configure=late)

    def test_tip_that_moves_during_the_check_fails(self):
        chain = Chain()

        def moving(fleet, _):
            fleet.tip_hashes = [chain.hashes[chain.tip], flipped(chain.hashes[chain.tip])]
        self.refused('tip moved during the check', chain, moving)

    def test_fixture_below_one_thousand_blocks_is_refused(self):
        self.refused('below the required range length', Chain(tip=999))

    def test_reader_that_accepts_an_undefined_protocol_fails(self):
        def accepting(_, backend):
            backend.status[(Fleet.readers[0], 'GetSubtreeRoots')] = blocks.OK
        self.refused('ended with status 0', configure=accepting)

    def test_gateway_that_admits_an_over_span_range_fails(self):
        def admitting(_, backend):
            backend.status[('gateway', 'GetBlockRange')] = blocks.OK
        self.refused('gateway GetBlockRange ended with status 0', configure=admitting)

    def test_over_span_request_names_10001_blocks(self):
        _, backend = self.run_check()
        self.assertIn(('gateway', 'GetBlockRange'), backend.calls)
        spans = []
        original = backend.serve

        def recording(source, method, body, expected):
            if method == 'GetBlockRange' and expected == blocks.INVALID_ARGUMENT:
                request = blocks.decode('BlockRange', body)
                spans.append(request.end.height - request.start.height + 1)
            return original(source, method, body, expected)
        backend.serve = recording
        with patch.object(blocks, 'direct', backend.direct):
            blocks._check_rejections(blocks._sources(Fleet(backend.chain), backend.call))
        self.assertEqual(spans, [10_001])


class CodecTests(unittest.TestCase):
    def test_messages_round_trip_through_the_checked_in_descriptor(self):
        body = blocks.encode('BlockRange', start=dict(height=1), end=dict(height=1_000))
        parsed = blocks.decode('BlockRange', body)
        self.assertEqual((parsed.start.height, parsed.end.height, list(parsed.poolTypes)), (1, 1_000, []))

    def test_subtree_protocol_and_range_pool_filter_are_different_enums(self):
        self.assertEqual(blocks.IRONWOOD_PROTOCOL, 2)
        self.assertEqual(blocks.enum_number('PoolType', 'IRONWOOD'), 4)
        self.assertEqual(blocks.UNDEFINED_PROTOCOL, 3)

    def test_malformed_bytes_fail_the_check(self):
        with self.assertRaises(blocks.CheckFailed):
            blocks.decode('CompactBlock', b'\xff\xff')


class Streamer:
    """A loopback CompactTxStreamer that counts every attempt."""

    def __init__(self, abort=None):
        self.attempts = 0
        self.abort = abort
        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
        handlers = dict(
            GetLatestBlock=grpc.unary_unary_rpc_method_handler(self.latest),
            GetBlockRange=grpc.unary_stream_rpc_method_handler(self.block_range))
        self.server.add_generic_rpc_handlers(
            (grpc.method_handlers_generic_handler(blocks.SERVICE, handlers),))
        self.target = f'127.0.0.1:{self.server.add_insecure_port("127.0.0.1:0")}'

    def __enter__(self):
        self.server.start()
        return self

    def __exit__(self, *_):
        self.server.stop(None)

    def latest(self, request, context):
        self.attempts += 1
        if self.abort:
            context.abort(self.abort, 'refused')
        return b'latest:' + request

    def block_range(self, request, context):
        self.attempts += 1
        yield b'first'
        yield b'second:' + request
        if self.abort:
            context.abort(self.abort, 'refused')


RETRY_POLICY = json.dumps(dict(methodConfig=[dict(
    name=[dict(service=blocks.SERVICE)],
    retryPolicy=dict(maxAttempts=4, initialBackoff='0.01s', maxBackoff='0.01s',
                     backoffMultiplier=1, retryableStatusCodes=['UNAVAILABLE']))]))


class DirectTests(unittest.TestCase):
    def test_unary_and_stream_return_raw_messages_in_order(self):
        with Streamer() as server:
            self.assertEqual(blocks.direct(server.target, 'GetLatestBlock', b'x'), [b'latest:x'])
            self.assertEqual(blocks.direct(server.target, 'GetBlockRange', b'y'), [b'first', b'second:y'])

    def test_expected_error_status_returns_messages_sent_before_it(self):
        with Streamer(abort=grpc.StatusCode.INVALID_ARGUMENT) as server:
            self.assertEqual(blocks.direct(server.target, 'GetLatestBlock', b'', expected=3), [])
            self.assertEqual(blocks.direct(server.target, 'GetBlockRange', b'', expected=3),
                             [b'first', b'second:'])
            with self.assertRaisesRegex(blocks.CheckFailed, 'status 3, expected 0'):
                blocks.direct(server.target, 'GetLatestBlock', b'')

    def test_one_attempt_even_with_a_retry_policy_and_the_control_retries(self):
        with Streamer(abort=grpc.StatusCode.UNAVAILABLE) as server:
            with patch.object(blocks, 'CHANNEL_OPTIONS',
                              blocks.CHANNEL_OPTIONS + (('grpc.service_config', RETRY_POLICY),)):
                with self.assertRaisesRegex(blocks.CheckFailed, 'status 14'):
                    blocks.direct(server.target, 'GetLatestBlock', b'')
            self.assertEqual(server.attempts, 1)
            enabled = tuple(option for option in blocks.CHANNEL_OPTIONS
                            if option[0] != 'grpc.enable_retries')
            with patch.object(blocks, 'CHANNEL_OPTIONS', enabled + (('grpc.service_config', RETRY_POLICY),)):
                with self.assertRaises(blocks.CheckFailed):
                    blocks.direct(server.target, 'GetLatestBlock', b'')
            self.assertGreater(server.attempts, 2)

    def test_unreachable_reader_fails_within_the_deadline(self):
        with Streamer() as server:
            port = server.target.rpartition(':')[2]
        with self.assertRaisesRegex(blocks.CheckFailed, 'status 14'):
            blocks.direct(f'127.0.0.1:{port}', 'GetLatestBlock', b'', timeout=2)

    def test_names_methods_and_deadlines_are_bounded(self):
        for reader in ('localhost:9067', 'zinder-index:9067', '127.0.0.1'):
            with self.assertRaisesRegex(blocks.CheckFailed, 'numeric IP:port'):
                blocks.direct(reader, 'GetLatestBlock', b'')
        with self.assertRaisesRegex(blocks.CheckFailed, 'unsupported'):
            blocks.direct('127.0.0.1:1', 'GetTaddressBalanceStream', b'')
        with self.assertRaisesRegex(blocks.CheckFailed, 'deadline'):
            blocks.direct('127.0.0.1:1', 'GetLatestBlock', b'', timeout=600)


if __name__ == '__main__':
    unittest.main()

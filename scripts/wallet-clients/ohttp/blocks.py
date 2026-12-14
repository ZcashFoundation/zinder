"""Block, latest-block, and Ironwood subtree checks through an OHTTP gateway.

`check_blocks` compares a cold external gateway with every direct private
reader at one frozen Regtest tip, and validates their answers against the
node. Messages use the checked-in lightwalletd descriptor set, so no generated
protobuf modules are needed. Results carry counts, heights, sizes, and
statuses only, never hashes, payloads, or reader addresses.
"""

import ipaddress
from pathlib import Path

import grpc
from google.protobuf import descriptor_pb2, descriptor_pool, message, message_factory

from probe import CheckFailed, require

DESCRIPTOR = (Path(__file__).resolve().parents[3]
              / 'crates/zinder-proto/generated/lightwalletd_compat_descriptor.bin')
PACKAGE = 'cash.z.wallet.sdk.rpc'
SERVICE = f'{PACKAGE}.CompactTxStreamer'
# NU6.3 consensus branch ID, the key of Ironwood in `getblockchaininfo.upgrades`.
IRONWOOD_BRANCH = '37a5165b'
MIN_RANGE_BLOCKS = 1_000
GATEWAY_MAX_SPAN = 10_000
SUBTREE_LEAVES = 1 << 16
OK = 0
INVALID_ARGUMENT = 3
DIRECT_TIMEOUT_SECONDS = 30.0
MAX_DIRECT_TIMEOUT_SECONDS = 120.0
# Retries stay off even if a service config with a retry policy reaches the
# channel; the proxy, DNS service config, and default 4 MiB cap stay out.
CHANNEL_OPTIONS = (
    ('grpc.enable_retries', 0),
    ('grpc.enable_http_proxy', 0),
    ('grpc.service_config_disable_resolution', 1),
    ('grpc.max_receive_message_length', 32 << 20),
)

_POOL = descriptor_pool.DescriptorPool()
for _file in descriptor_pb2.FileDescriptorSet.FromString(DESCRIPTOR.read_bytes()).file:
    _POOL.Add(_file)
_METHODS = _POOL.FindServiceByName(SERVICE).methods_by_name


def enum_number(enum_name, value_name):
    return _POOL.FindEnumTypeByName(f'{PACKAGE}.{enum_name}').values_by_name[value_name].number


# The subtree request names a ShieldedProtocol (ironwood = 2). A range's pool
# filter names a PoolType (IRONWOOD = 4); the default range sends no filter.
IRONWOOD_PROTOCOL = enum_number('ShieldedProtocol', 'ironwood')
UNDEFINED_PROTOCOL = len(_POOL.FindEnumTypeByName(f'{PACKAGE}.ShieldedProtocol').values)


def _message_class(message_name):
    return message_factory.GetMessageClass(_POOL.FindMessageTypeByName(f'{PACKAGE}.{message_name}'))


def encode(message_name, **fields):
    """Serializes one lightwalletd message; nested messages may be dicts."""
    return _message_class(message_name)(**fields).SerializeToString(deterministic=True)


def decode(message_name, payload):
    """Parses one lightwalletd message, failing the check on malformed bytes."""
    try:
        return _message_class(message_name).FromString(payload)
    except message.DecodeError:
        raise CheckFailed(f'a {message_name} message did not decode') from None


def _numeric_target(reader):
    host, separator, port = reader.rpartition(':')
    require(separator and port.isdigit(), 'a direct reader must be a numeric IP:port')
    try:
        ipaddress.ip_address(host.removeprefix('[').removesuffix(']'))
    except ValueError:
        raise CheckFailed('a direct reader must be a numeric IP:port') from None
    return reader


def direct(reader, method, body, *, expected=OK, timeout=DIRECT_TIMEOUT_SECONDS):
    """Sends one raw gRPC request over private h2c and returns the reply messages.

    The call makes exactly one attempt under a bounded deadline. It fails
    unless the final gRPC status equals `expected`; with an expected error,
    it returns the messages sent before that status.
    """
    rpc = _METHODS.get(method)
    require(rpc is not None and not rpc.client_streaming, 'unsupported CompactTxStreamer method')
    require(0 < timeout <= MAX_DIRECT_TIMEOUT_SECONDS, 'direct deadline is out of bounds')
    path = f'/{SERVICE}/{method}'
    replies = []
    status = OK
    with grpc.insecure_channel(_numeric_target(reader), options=list(CHANNEL_OPTIONS)) as channel:
        try:
            if rpc.server_streaming:
                for reply in channel.unary_stream(path)(body, timeout=timeout):
                    replies.append(reply)
            else:
                replies.append(channel.unary_unary(path)(body, timeout=timeout))
        except grpc.RpcError as error:
            status = error.code().value[0]
    require(status == expected, f'direct {method} ended with status {status}, expected {expected}')
    return replies


def _sources(fleet, call):
    readers = list(fleet.readers)
    require(len(readers) >= 2, 'the fleet must name at least two direct readers')

    def gateway(method, body, expected=OK):
        return list(call(method, body, expected=expected))

    def reader(address):
        return lambda method, body, expected=OK: direct(address, method, body, expected=expected)

    return [('gateway', gateway)] + [(f'reader {n}', reader(address))
                                     for n, address in enumerate(readers, 1)]


def _agreed(sources, method, body, expected=OK):
    """Returns the gateway's messages after every reader sent the same bytes."""
    answers = [(label, fetch(method, body, expected)) for label, fetch in sources]
    first = answers[0][1]
    for label, replies in answers[1:]:
        require(replies == first, f'{label} and the gateway sent different {method} bytes')
    return first


def _internal_hash(rpc_hex):
    hashed = bytes.fromhex(rpc_hex)
    require(len(hashed) == 32, 'the node returned a malformed block hash')
    return hashed[::-1]


def _node_tip(fleet):
    height = int(fleet.rpc('getblockcount', []))
    return height, _internal_hash(fleet.rpc('getbestblockhash', []))


def _node_chain(fleet, tip):
    """Reads hash, parent, time, and tree sizes for heights 0 through tip."""
    chain = {}
    for height in range(tip + 1):
        block = fleet.rpc('getblock', [str(height), 1])
        require(int(block['height']) == height, 'the node returned a different height')
        trees = block.get('trees') or {}
        require(height == 0 or 'time' in block, 'the node omitted a block time')
        chain[height] = dict(
            hash=_internal_hash(block['hash']),
            parent=_internal_hash(block['previousblockhash']) if height else None,
            time=block.get('time'),
            sizes=tuple(int((trees.get(pool) or {}).get('size', 0))
                        for pool in ('sapling', 'orchard', 'ironwood')))
    return chain


def _check_latest(sources, tip, tip_hash):
    replies = _agreed(sources, 'GetLatestBlock', encode('ChainSpec'))
    require(len(replies) == 1, 'GetLatestBlock must send one message')
    latest = decode('BlockID', replies[0])
    require(latest.height == tip, 'GetLatestBlock height differs from the node tip')
    require(len(latest.hash) == 32 and latest.hash == tip_hash,
            'GetLatestBlock hash differs from the node tip hash')
    return dict(height=latest.height, hash_bytes=len(latest.hash), message_bytes=len(replies[0]))


def _check_tip_block(sources, tip, chain):
    replies = _agreed(sources, 'GetBlock', encode('BlockID', height=tip))
    require(len(replies) == 1, 'GetBlock must send one message')
    block = decode('CompactBlock', replies[0])
    require(block.height == tip, 'GetBlock returned another height')
    require(block.hash == chain[tip]['hash'], 'GetBlock hash differs from the node tip hash')
    require(block.prevHash == chain[tip]['parent'], 'GetBlock parent differs from the node')
    return dict(height=block.height, message_bytes=len(replies[0]))


def _pool_counts(block):
    indexes = [tx.index for tx in block.vtx]
    require(indexes == sorted(set(indexes)), 'compact transaction indexes are not increasing')
    require(all(len(tx.txid) == 32 for tx in block.vtx), 'a compact transaction id is malformed')
    return (sum(len(tx.outputs) for tx in block.vtx),
            sum(len(tx.actions) for tx in block.vtx),
            sum(len(tx.ironwoodActions) for tx in block.vtx))


def _check_range(sources, tip, chain):
    replies = _agreed(sources, 'GetBlockRange',
                      encode('BlockRange', start=dict(height=1), end=dict(height=tip)))
    require(len(replies) == tip, 'GetBlockRange did not send every height from 1 to the tip')
    blocks = []
    for height, payload in enumerate(replies, 1):
        block = decode('CompactBlock', payload)
        node = chain[height]
        require(block.height == height, 'GetBlockRange sent a missing or reordered height')
        require(len(block.hash) == 32 and block.hash == node['hash'],
                'a range block hash differs from the node')
        require(block.prevHash == node['parent'], 'a range parent hash differs from the node')
        require(height == 1 or block.prevHash == blocks[-1].hash, 'range blocks do not link')
        require(block.time == node['time'], 'a range block time differs from the node')
        require(not block.header, 'a range block carries a header')
        sizes = (block.chainMetadata.saplingCommitmentTreeSize,
                 block.chainMetadata.orchardCommitmentTreeSize,
                 block.chainMetadata.ironwoodCommitmentTreeSize)
        require(sizes == node['sizes'], 'range tree sizes differ from the node')
        added = tuple(now - before for now, before in zip(sizes, chain[height - 1]['sizes']))
        require(_pool_counts(block) == added,
                'range outputs or actions differ from the node tree growth')
        blocks.append(block)
    require(blocks[-1].hash == chain[tip]['hash'], 'the range does not end at the tip hash')
    return blocks, dict(start=1, end=tip, blocks=len(blocks),
                        message_bytes=sum(len(payload) for payload in replies))


def _check_ironwood(fleet, blocks, chain, tip):
    upgrades = fleet.rpc('getblockchaininfo', [])['upgrades']
    require(IRONWOOD_BRANCH in upgrades, 'the node schedule has no Ironwood activation')
    activation = int(upgrades[IRONWOOD_BRANCH]['activationheight'])
    require(2 <= activation < tip, 'the range does not cross Ironwood activation')
    before = blocks[:activation - 1]
    require(all(_pool_counts(block)[2] == 0 for block in before)
            and chain[activation - 1]['sizes'][2] == 0,
            'Ironwood notes appear before activation')
    actions = _pool_counts(blocks[activation - 1])[2]
    require(actions > 0, 'the Ironwood activation block has no Ironwood actions')
    return dict(activation_height=activation, actions_at_activation=actions,
                tree_size_at_activation=chain[activation]['sizes'][2],
                tree_size_at_tip=chain[tip]['sizes'][2], blocks_after_activation=tip - activation + 1)


def _check_subtrees(fleet, sources, chain, tip):
    replies = _agreed(sources, 'GetSubtreeRoots',
                      encode('GetSubtreeRootsArg', startIndex=0, shieldedProtocol=IRONWOOD_PROTOCOL,
                             maxEntries=1))
    node = fleet.rpc('z_getsubtreesbyindex', ['ironwood', 0, 1])
    require(node.get('pool') == 'ironwood' and int(node.get('start_index', -1)) == 0,
            'the node answered for another pool or index')
    subtrees = node.get('subtrees')
    require(isinstance(subtrees, list) and len(subtrees) <= 1, 'the node subtree list is malformed')
    tree_at_tip = chain[tip]['sizes'][2]
    if not subtrees:
        require(tree_at_tip < SUBTREE_LEAVES, 'the node lists no root for a completed subtree')
        require(not replies, 'Zinder sent an Ironwood subtree root the node does not have')
        return dict(outcome='empty', roots=0, tree_size_at_tip=tree_at_tip)
    require(len(replies) == 1, 'Zinder omitted the node Ironwood subtree root')
    root = decode('SubtreeRoot', replies[0])
    completing = int(subtrees[0]['end_height'])
    require(1 <= completing <= tip, 'the node subtree completes outside the range')
    require(chain[completing - 1]['sizes'][2] < SUBTREE_LEAVES <= chain[completing]['sizes'][2],
            'the node subtree does not complete where the tree reaches its first subtree')
    expected_root = bytes.fromhex(subtrees[0]['root'])
    require(len(expected_root) == 32 and root.rootHash == expected_root,
            'the Ironwood subtree root differs from the node')
    require(root.completingBlockHeight == completing, 'the completing height differs from the node')
    # lightwalletd sends completingBlockHash in RPC byte order, unlike CompactBlock.hash.
    require(root.completingBlockHash == chain[completing]['hash'][::-1],
            'the completing block hash differs from the node in RPC byte order')
    return dict(outcome='positive', roots=1, completing_height=completing,
                tree_size_at_tip=tree_at_tip)


def _check_rejections(sources):
    undefined = encode('GetSubtreeRootsArg', startIndex=0, shieldedProtocol=UNDEFINED_PROTOCOL,
                       maxEntries=1)
    for label, fetch in sources:
        require(not fetch('GetSubtreeRoots', undefined, INVALID_ARGUMENT),
                f'{label} sent roots for an undefined shielded protocol')
    span = GATEWAY_MAX_SPAN + 1
    over_span = encode('BlockRange', start=dict(height=1), end=dict(height=span))
    require(not sources[0][1]('GetBlockRange', over_span, INVALID_ARGUMENT),
            'the gateway streamed an over-span range')
    return dict(undefined_protocol=dict(protocol=UNDEFINED_PROTOCOL, status=INVALID_ARGUMENT,
                                        sources=len(sources)),
                over_span=dict(span=span, status=INVALID_ARGUMENT, sources=1))


def check_blocks(fleet, call):
    """Checks latest block, tip block, full range, and Ironwood subtrees at a frozen tip.

    `call(method, body, *, expected)` reaches the gateway through the relay and
    returns its reply messages. `fleet` names the direct readers, the node's
    JSON-RPC, and the expected tip. Every source must send identical bytes,
    and those bytes must match the node, whose tip must not move meanwhile.
    """
    sources = _sources(fleet, call)
    tip = int(fleet.tip)
    require(tip >= MIN_RANGE_BLOCKS, 'the fixture tip is below the required range length')
    opening = _node_tip(fleet)
    require(opening[0] == tip, 'the node tip differs from the frozen fixture tip')
    latest = _check_latest(sources, tip, opening[1])
    chain = _node_chain(fleet, tip)
    require(chain[tip]['hash'] == opening[1], 'the node changed its tip hash')
    tip_block = _check_tip_block(sources, tip, chain)
    blocks, block_range = _check_range(sources, tip, chain)
    ironwood = _check_ironwood(fleet, blocks, chain, tip)
    subtrees = _check_subtrees(fleet, sources, chain, tip)
    rejections = _check_rejections(sources)
    require(_node_tip(fleet) == opening, 'the node tip moved during the check')
    return dict(tip_height=tip, tip_stable=True, direct_readers=len(sources) - 1,
                latest_block=latest, tip_block=tip_block, block_range=block_range,
                ironwood=ironwood, ironwood_subtrees=subtrees, rejections=rejections)

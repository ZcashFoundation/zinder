# ADR-0006: Keep node access behind one source boundary

Status: Accepted

## Context

Zinder reads the chain from an admitted Zcash validator and serves it through its own protocols. The two boundaries sit next to each other but change for different reasons. If they share types or owners, a node transport type can leak into canonical storage, a query handler can quietly fall back to the node, and a compatibility schema can shape the native API.

Fresh construction also needs more than one block per call. A round trip per block leaves the writer idle, while an unbounded range call can exceed node, network, or process memory limits. The fetch must also notice when the node's chain changed between the caller's cursor and the returned blocks.

## Decision

1. **`zinder-source` owns all node communication.** Fetching blocks, reading the mempool, receiving tip notifications, and broadcasting transactions sit behind traits in that crate. Only `zinder-source` depends on node client libraries, JSON-RPC libraries, and node response types. Its adapters return normalized Zinder values and typed source errors.
2. **`zinder-proto` owns every service protocol.** It holds the native wallet, Explorer, ingest control, and operations protobufs and the vendored lightwalletd protocol. `zinder-core` exposes no generated protobuf types. `zinder-store` exposes protobuf codecs only for the messages it persists or streams, such as the stored `CompactBlock` ([ADR-0002](0002-serialization-and-byte-order.md)).
3. **Capabilities are discovered by behavior.** An adapter reports what the node can do, such as serving full history or a mempool stream. A version string is diagnostic, not the compatibility contract. From-genesis construction requires archive history, confirmed by `pruned: false`, at every writer admission that starts it; the lower-level construction loaders are builder primitives that take that admission as given. An unknown storage mode fails archive admission. Following an existing store can admit a pruned validator under Decision 9.
4. **One decoder of record parses consensus bytes.** `zinder_source::decode` decodes every raw block and transaction Zinder reads, in bulk canonical construction, live tip-following, the mempool, broadcast, snapshot attestation, Darkside, and the Cipherscan coinbase reader. It returns Zinder values and a typed `DecodeError`, and no decoding-library type appears in its public signatures. It decodes every transaction version through `zebra-chain`, so writers and readers share one decision about the consensus bytes Zinder admits. The [node source boundary](../architecture/node-source-boundary.md#decoding-blocks-and-transactions) specifies the checks the decoder adds and how it identifies a newer protocol. The indexer also uses this boundary to project compact scan witnesses from admitted blocks. The portable wallet has one separate verification step. For a version 4 transaction, `zinder-core` compares the disclosed Sapling fields with its previously authenticated transaction bytes using the pinned `TransactionBytes::read`. Parsing happens only after the block identity and transaction Merkle root match the proof. A wallet can perform this check without linking the node adapter. No other production module decodes consensus bytes. The `decoder_containment` test in `zinder-source` and `scripts/check-zcash-upstream-alignment.sh` enforce these rules. Rather than maintaining an in-tree custom structural wire parser, eliminating eager elliptic-curve decompression overhead during historical bulk parsing relies on contributing or adopting lazy curve-point decoding upstream in `zebra-chain`.
5. **Readers never use the node as a fallback for indexed data.** Query and compatibility runtimes serve blocks, tree states, and activations from Zinder's stores. They call the node only to broadcast transactions, to read the recommended fee for `GetStandardFee`, to verify each broadcast endpoint, to probe node health for readiness, and, in the light-wallet compatibility composition, for its node-backed reads ([ADR-0023](0023-deployment-profiles.md)). Those reads are checked against the served tip ([ADR-0003](0003-epoch-bound-reads-and-storage-roles.md) decision 7). No node answer stands in for data a store is meant to hold. When stored data is missing, the request fails explicitly.
6. **Historical fetches are bounded segments.** A segment request carries a cursor, a maximum block count, a maximum response size, and optional authenticated upstream-tip context. Every adapter must:
   - observe the node's tip before choosing its range, except when the request carries a caller-authenticated `(tip_height, reorg_window_blocks)` bound establishing that the entire requested range lies strictly below `tip_height - reorg_window_blocks` (adapters still observe the node's tip inside or at the reorg-window boundary, on short chains, during live following, and on any missing-block or parent-hash discontinuity);
   - return a revert when the cursor block is no longer on the node's selected chain;
   - check that the returned blocks form one parent-linked sequence;
   - enforce both limits; and
   - return typed errors for unavailable blocks, incoherent observations, protocol mismatches, and oversized responses.
7. **The JSON-RPC adapter fetches a segment as one batch.** It sends one height-keyed `getblock` request per block in a single batch and skips a separate hash lookup, because the decoded block carries its own hash and parent hash. Zakura refuses batches above 1,000 entries, so ingest refuses a segment size above 1,000 at configuration load. The writer adapts the segment size below that limit from observed response sizes.
8. **A source kind is supported only when a runtime wires it.** Ingest selects `zebra-json-rpc` (default) or `zebra-indexer-grpc` (`ZebraIndexerBlockSource`, paired with the JSON-RPC control plane and requiring `node.indexer_grpc_addr` plus any configured `node_fallbacks.<N>.indexer_grpc_addr`). When configured, the indexer gRPC endpoint also carries streaming mempool updates.

9. **An existing READY canonical store can follow a pruned validator.** The store must already be verified and admitted, under any composition, lean or `--full-blocks`. The `reorg_safety_margin` is the store's effective reorg window, including a window the writer raised. The recovery floor is computed from the store's settled tip and first retained height.

   ```text
   required_recovery_floor = store.settled_tip.saturating_sub(reorg_safety_margin).max(store.first_retained_height)
   ```

   On short chains where `store.settled_tip <= reorg_safety_margin`, the floor clamps to `store.first_retained_height`. Startup admission uses the window the writer opens the store with: a configured window above the persisted one raises it, and one below it refuses startup, as the writer's own open does, because a window is never lowered in place. The validator's horizon is `node.earliest_retained_height`, the `pruneheight` its `getblockchaininfo` reports with `pruned: true`. It is the inclusive start of the contiguous range of full block bodies the validator retains through its tip, so `node.earliest_retained_height <= required_recovery_floor` means the validator covers the closed interval `[required_recovery_floor, node.tip]`. Zero is a valid horizon. A horizon that is missing, null, not an unsigned 32-bit integer, or above the `blocks` tip of the same response is unverifiable, and an unverifiable horizon never qualifies. An archive report carries no horizon, so `pruned: false` beside a non-null `pruneheight` is a contradictory report, treated as an unverifiable horizon and never as archive storage. Admission applies the rule at startup to every configured endpoint, to every standby the failover evaluates against the follower's current floor, and to the active validator throughout following. [ADR-0007](0007-node-failure-recovery-and-transport-policy.md) decision 11 defines what a shortfall does.

10. **An admitted validator is the sole upstream authority.** Tip observation, historical fetch, snapshot attestation, raw-transaction forwarding, and broadcast use admitted validator RPCs. Ordered validator failover follows [ADR-0007](0007-node-failure-recovery-and-transport-policy.md) and [ADR-0015](0015-wallet-runtime-composition.md). The proposed P2P `NODE_TREE_ROOTS` capability is outside this boundary. Reconsider it only when an admitted validator RPC exposes verifiable roots.

11. **Ingest checks a block's transactions against its header.** Before building any artifact from a block, ingest decodes it with `zinder_source::decode::decode_block`, which hashes the transaction IDs, in block order, into the header's Merkle root and rejects a block whose root differs or that lists a transaction ID twice. A decoded block has therefore already passed this check. Either failure, `TransactionMerkleRootMismatch` or `DuplicateTransactionId`, is reported with the block's height and stops the writer before any write. For version 5 and later transactions the transaction ID leaves out authorizing data (ZIP 244), so this check does not cover signatures or proofs. [Chain ingestion](../architecture/chain-ingestion.md) places the check in the commit pipeline.

Continuous following uses one block update at a time rather than treating a historical segment as a live stream ([ADR-0009](0009-ingest-lifecycle-and-construction.md)). [Node source boundary](../architecture/node-source-boundary.md) describes the adapters, the capability model, and node authentication.

Verified snapshot bootstrap uses the configured `NodeSource` to attest the chain identity, activation schedule, final trees, subtree roots, and sampled block commitments before publication. [ADR-0024](0024-verified-edge-snapshot-bootstrap.md).

## Evidence

- Decision 3 and Decision 9, archive construction and pruned admission: External constraint. A pruned validator cannot provide a block below its retained horizon. RPC evidence of that horizon is a prerequisite for qualifying any pruned source.
- Decision 5, the light-wallet composition's node-backed reads: judgment on measured cost. [ADR-0023](0023-deployment-profiles.md) decision 4 records the measurements, and [ADR-0003](0003-epoch-bound-reads-and-storage-roles.md) decision 7 records the verification of each answer.
- Decision 4, retaining `zebra-chain` for both bulk construction and tip-following ([#602](https://github.com/ZcashFoundation/zinder/issues/602)): Judgment. Reaffirming `zebra-chain` preserves a single consensus-upgrade decoder aligned with Zinder's pinned node cohort and avoids maintaining an independent transaction wire parser in-tree, while keeping upstream lazy curve-point decoding in `zebra-chain` as the clean path to recover historical `block_parse` CPU cost once upstream support lands. Keeping the library behind one module bounds the code a new transaction format or a second decoding backend touches.
- Decision 4, version 7 through `zebra-chain`: External constraint and judgment. `zebra-chain` 20.0.0 wraps the `zcash_primitives` 0.32.0 transaction and decodes version 1 through 7, including ZIP 233 NSM value pool deltas and the NU8 branch, so one library reads every version. Its parser skips the transaction-local version 7 rules, so the decoder applies them after the parse, and a differential test checks that the decoder accepts a version 7 transaction only when the ZIP 248 byte layer validates it. Because the version 7 format and NU8 branch ID are evolving protocol specifications, the stack is pinned to exact versions, and a specification change reaches Zinder only through a pin bump that the NU8 fixture tests re-certify.
- Decision 9, the safety margin and recovery interval: Judgment. A margin of one effective reorg window reserves history below the settled tip, limited by the store's first retained height. A live probe of a pruned Zakura 1.8.6 Regtest node showed that `pruneheight` is the inclusive start of the contiguous retained range, starts at `0` when pruning is enabled on an archive, and survives a restart. Below it `getblock` fails at every verbosity, while `getblockheader` and `z_gettreestate` still answer. Mainnet and Testnet horizons are not yet probed. A validator whose retained range is not contiguous through its tip, or a recovery request outside the admitted interval, reopens the rule.
- Decision 10: Judgment. Validator RPCs preserve one admitted chain authority. A validator RPC that exposes verifiable note-commitment roots would reopen root sourcing. P2P `NODE_TREE_ROOTS` is an External constraint of the draft in [zcash/zips#1470](https://github.com/zcash/zips/pull/1470).
- Decision 11: External constraint and judgment. The header commits to the transaction IDs, so the check needs only the block in hand and makes a node or proxy that pairs a valid header with altered transactions stop ingest instead of corrupting the store. The Bitcoin-inherited tree pairs an unpaired last node with itself, so a repeated trailing transaction keeps the root (CVE-2012-2459); rejecting a repeated ID closes that gap, as Zebra's block verifier does. Checking authorizing data needs the header's `hashBlockCommitments`, which also commits to the chain history root (ZIP 221), and ingest does not hold that root.

## Consequences

- Node transports can change without changing wallet or Explorer APIs.
- Native protocol vocabulary is not copied from compatibility protocols unless the concepts are identical.
- Readers keep serving stored data while the node is down, and a request that needs missing data fails instead of waiting on the node. A node-backed read fails while the node is down.
- Every new protocol message and every new node capability has one owner.
- Construction amortizes request overhead across a bounded segment and detects reorgs through typed updates and errors, not partial batches.
- Adding a new node kind takes an adapter plus explicit runtime wiring and validation.
- Pruned following requires verified retained-history coverage over RPC. Archive construction still supplies missing history.

## Alternatives rejected

- **Letting query handlers call the node for missing data.** It hides storage gaps, ties reader availability to the node, and returns answers that are not bound to the reader's chain epoch.
- **Exposing node response types to storage or query crates.** A node release would then change Zinder's storage and public APIs.
- **Version-based compatibility.** A version string does not say what a node actually serves, and Zebra and Zakura share protocols across different version lines.
- **One block per call during construction.** Round-trip latency would leave the writer idle.
- **Unbounded range calls.** One call could exceed node, network, or process memory limits.
- **A `getblockhash` call before each `getblock`.** The decoded block already provides the identity and continuity checks, so the extra call only adds a round trip.
- **An in-process `zebra-network` adapter for Dandelion++ broadcast, P2P tip vouching, or raw-transaction fallback.** A peer can answer for a different epoch, weakening eclipse resistance. The peer stack exceeds the bounded process resource model in [ADR-0005](0005-bounded-process-memory.md), one client cannot provide meaningful Dandelion++ propagation, and peers do not guarantee historical transaction bytes. [#709](https://github.com/ZcashFoundation/zinder/issues/709) closed as `wontfix`.
- **An in-tree custom structural wire-slice parser for bulk canonical construction ([#602](https://github.com/ZcashFoundation/zinder/issues/602)).** Skipping `zebra_chain::Transaction::zcash_deserialize` in historical builds would reclaim eager elliptic-curve decompression CPU time immediately, but creates a parallel parser security surface that must track every ZIP-244 digest rule, transaction format, and future consensus branch across upgrades without divergence from `zebra-chain`. Maintaining lazy decoding upstream in `zebra-chain` preserves the single-decoder trust boundary without carrying git-forked dependencies or duplicated parsing rules.

## Revision history

- 2026-12-15. Decision 4 distinguishes the indexer admission path from the portable wallet check of a disclosed version 4 transaction.
- 2026-12-15. Decision 4 advances the decoder stack to `zebra-chain` 20.0.0 and the released `librustzcash` cohort matching Zebra 8.0.0 (`orchard =0.17.0`, `sapling-crypto =0.10.0`, `zcash_address =0.15.0`, `zcash_keys =0.18.0`, `zcash_primitives =0.32.0`, `zcash_protocol =0.12.0`, `zcash_transparent =0.13.0`, and transitive `zcash_script 0.7.0`).

- 2026-12-11. Decision 4 advances the decoder stack to `zebra-chain` 19.0.0 and the `librustzcash` `-pre.1` cohort (`zcash_primitives =0.32.0-pre.1`), picking up `ZTxAuthTransH_v7` authorizing digests and all-uppercase Bech32/Bech32m address decoding.

- 2026-12-11. Decision 4 decodes every transaction version through `zebra-chain` 18.0.0 and its librustzcash pre-release stack, replacing the second version 7 backend and its pre-release containment rules.

- 2026-12-10. Decision 4 moves the version 7 and NU8-branch backend from Zakura's git-patched crates to the published librustzcash pre-releases (`zcash_primitives =0.32.0-pre.0` and `zcash_protocol =0.12.0-pre.0`), removes git dependency exceptions, and enforces direct-edge pre-release containment across all dependency keys.

- 2026-12-08. Decision 4 refuses version 7 under another version group ID, an undecoded bundle, or an undefined post-quantum output format and scheme as a newer protocol, so ingest holds below it rather than reading malformed bytes.

- 2026-12-06. Decision 4 names `zinder_source::decode` as the one decoder of record and adds its Zakura backend for version 7 transactions and for branches only Zakura knows, both enforced by a containment test. Added Decision 11: `decode_block` checks each block's transactions against the header Merkle root before any write.

- 2026-11-29. Decisions 3 and 9 describe the implemented pruned-follow admission: `pruneheight` is the validator's horizon, the safety margin is the effective reorg window, and an unverifiable horizon never qualifies.

- 2026-11-28. Reaffirmed Decision 4 (`zebra-chain` for both bulk construction and tip-following, deferring lazy curve-point decoding to upstream `zebra-chain`) and closed [#602](https://github.com/ZcashFoundation/zinder/issues/602).
- 2026-11-28. Reaffirmed validator-only authority and recorded the pruned live-follow admission gate.
- 2026-11-25. Clarified Decision 8 to wire `zebra-indexer-grpc` (`ZebraIndexerBlockSource`) alongside `zebra-json-rpc` (`ZebraJsonRpcSource`).
- 2026-11-25. Clarified Decision 6 to allow adapters to skip per-segment `tip_id()` polls strictly below caller-authenticated `tip_height - reorg_window_blocks` while preserving parent-hash linkage checks and in-window or discontinuity tip observation.
- 2026-11-24. Linked ADR-0024 for validator attestation before snapshot publication.
- 2026-11-23. Decision 5 adds the light-wallet composition's node-backed reads to the reasons a reader calls the node.
- 2026-11-23. Evidence records what decision 5 rests on.

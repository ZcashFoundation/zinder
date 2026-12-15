# ADR-0025: Terminate Oblivious HTTP at an external gateway

Status: Accepted

## Context

Direct wallet connections expose both the request and the client's network
address to the server. Oblivious HTTP (OHTTP) splits those observations
between an independent relay, which sees the client's address but only sealed
bytes, and a gateway, which sees the request but not the address. ZIP 318
also treats the light-wallet server as an adversary that observes
synchronization, so what a server records matters whatever the transport.

A deployed gateway already serves lightwalletd clients this way.
`zodl-ohttp` decapsulates chunked OHTTP and forwards native lightwalletd
`CompactTxStreamer` gRPC, server streams included, to one backend address.
The ZODL Android app sends all sync through it by default and does not fall
back to clearnet when the gateway is unreachable. Slipstream and the ZODL
Swift SDK carry clients for it. A Zinder that serves those wallets privately
therefore sits behind a gateway that Zinder neither builds nor operates.

This decision defines Zinder's side of that boundary for
[#707](https://github.com/ZcashFoundation/zinder/issues/707): what a
gateway-fronted Zinder serves, and what it leaves to the gateway.
The [compatibility reference](../reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway)
records which configurations have been tested and which checks remain.

## Decision

1. **Use an external lightwalletd-gRPC gateway.** The supported OHTTP route
   runs from the wallet through an independent relay to a third-party gateway
   that speaks lightwalletd gRPC, with `zinder-compat-lightwalletd` as the
   gateway's backend. `zodl-ohttp` is the deployed example. `bin/zinder`
   holds no HPKE private keys, opens no decapsulation listener, and ships no
   gateway. The route carries `CompactTxStreamer` only; native `WalletQuery`
   and gRPC-Web are not part of it.
2. **Serve the gateway as a qualified backend.** A compat listener that a
   gateway fronts meets this profile:
   - It accepts cleartext HTTP/2 with prior knowledge (h2c) from the gateway
     over a private network, because the gateway's upstream client does not
     use TLS.
   - It answers with uncompressed (`identity`) messages and `grpc-status` in
     trailers, and it honors `grpc-timeout`.
   - It answers every unary call, or fails it with a retryable status, within
     the gateway's unary deadline (10 seconds in `zodl-ohttp`).
   - It sends a stream's first message, and each next one, within the
     gateway's idle bound (20 seconds), and ends the stream within the
     gateway's total bound (80 seconds).
   - Every reader instance the gateway can send a request to gives the same
     answer at the same tip. The `GetLatestBlock` hash is byte-identical to
     the `CompactBlock.hash` at that height.
3. **Admit the gateway as one aggregator peer.** Every wallet behind a
   gateway arrives from the gateway's address, often over connections the
   gateway pools. A listener that serves a gateway applies only process-wide
   limits to that peer instead of per-client quotas, and the relay owns
   per-client limits. The gateway sends no client address and Zinder asks for
   none, because forwarding one would recreate the link the relay removes.
   [ADR-0007](0007-node-failure-recovery-and-transport-policy.md) decision 10
   owns the listener mechanism.
4. **Bound server streams over chunked OHTTP.** Server streams, including
   `GetBlockRange`, `GetBlockRangeNullifiers`, `GetSubtreeRoots`,
   `GetAddressUtxosStream`, and `GetMempoolStream`, cross the gateway as
   chunked OHTTP responses that the gateway seals and forwards as data
   arrives.
   - **Block count.** The gateway refuses a range whose span exceeds its cap
     (10,000 blocks in `zodl-ohttp`) with `INVALID_ARGUMENT` before
     forwarding it, and ZODL clients halve the span and retry.
   - **Bytes.** Qualify only sealed responses below 256 MiB. Size wallet
     ranges to include the cost of sealing. The size check in
     `zodl-ohttp-client` 2.6.0 allows up to 269,484,032 sealed bytes
     (257 MiB) and at most 64 KiB of plaintext per chunk.
   - **Mempool.** `GetMempoolStream` crosses as a long poll that the gateway
     ends on its own silence bounds or on a new block.
5. **Leave key publication and HPKE suites to the gateway.** Wallets obtain
   key configurations from the gateway in use, and Zinder publishes none.
   `GetLightdInfo` and `ServerInfo` carry no HPKE key configuration. The
   deployed gateway serves `application/ohttp-keys` at `GET /ohttp-configs`
   with `max-age` 300, alongside an Ed25519-signed envelope that clients pin.
   It uses `DHKEM(X25519, HKDF-SHA256)`, `HKDF-SHA256`, and `AES-128-GCM`.
6. **Leave replay protection to the gateway.** The deployed gateway keeps the
   digest of every Encapsulated Request for its replay window (600 seconds in
   `zodl-ohttp`) in a store that survives gateway restarts, and it refuses
   every request while that store is unavailable. It can hold writes,
   `SendTransaction` included, until the digest has replicated. That wait is
   off by default. The gateway can refuse inner requests outside a freshness
   window. It never resends or hedges a `SendTransaction` that may have
   reached Zinder. Zinder keeps no replay state of its own. Every compat
   read is free of side effects, and a repeated `SendTransaction` returns
   the duplicate outcome.
7. **Keep request parameters apart from client addresses in logs.** Public
   listeners (`zinder-query`, `zinder-compat-lightwalletd`, and
   `zinder-explorer`) never log or retain a client address together with
   request parameters. The rule applies to direct clients as well as to a
   gateway peer.
   - **Client addresses.** No log event, span attribute, or metric label
     carries a client address, whether it is the TCP peer, the address a
     PROXY preface names, or `x-zinder-client-address`. A listener keeps a
     client address only in memory. Its receive-slot and block-range
     admission entries for a client end when the client's last call ends.
     The TCP peer or PROXY-preface address also stays in the connection's
     transport metadata until the connection closes, so an idle keep-alive
     connection holds it after its last call.
   - **Request parameters.** Heights, ranges, transaction IDs, transparent
     addresses and scripts, subtree indexes, and resume cursors never appear
     in a metric label or in an event at `info` or above. They may appear in
     `debug` and `trace` events, which carry no connection identifier.

   [Client addresses and request parameters](../architecture/service-operations.md#client-addresses-and-request-parameters)
   describes how the listeners apply the rule.
8. **Interoperate with the deployed client if Zinder builds a gateway.** A
   gateway that Zinder ships, if one is ever built, interoperates with
   `zodl-ohttp-client` 2.6.0 through an independent relay. It uses the same
   chunked OHTTP media types, HPKE suite, and signed key envelope, and carries
   lightwalletd gRPC as the inner protocol. It accepts sealed requests up to
   10 MiB, padded by the client to multiples of 4 KiB (16 or 32 KiB for
   `SendTransaction`). It uses the response bounds in decision 4.

## Evidence

The `zodl-ohttp` citations are to
[`zodl-inc/zodl-ohttp` at `ecf9134`](https://github.com/zodl-inc/zodl-ohttp/tree/ecf9134b2db8178837fa82f246833d2191b82219).

- Decision 1, route: External constraint. The gateway's upstream client
  speaks native gRPC over h2c to one configured backend
  ([`gateway/src/lwd.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/lwd.rs#L74-L83)),
  and the repository contains no gRPC-Web code. ZODL Android's automatic
  mode stays on the gateway with automatic fallback disabled
  ([`ServerFallbackPolicy.kt`](https://github.com/zodl-inc/zodl-android/blob/2dc3f4c4a84d78141aaf92868d2ae8b6b9237eac/ui-lib/src/main/java/co/electriccoin/zcash/ui/common/model/ServerFallbackPolicy.kt#L5-L19)).
  Slipstream never dials a gateway host directly
  ([`core/src/connector.rs`](https://github.com/zodl-inc/slipstream/blob/245a2d2aa1f2bcd5d932d992eff759ad8efaf248/core/src/connector.rs#L502-L516)),
  and the Swift SDK ships an OHTTP service
  ([`LightWalletOHTTPService.swift`](https://github.com/zodl-inc/zodl-swift-wallet-sdk/blob/0571cb4e435fcb107541a59f71688268134e8a75/Sources/ZODLSwiftWalletSDK/Modules/Service/OHTTP/LightWalletOHTTPService.swift)).
  The deployment fixtures admit only
  `POST /cash.z.wallet.sdk.rpc.CompactTxStreamer/*` for the gateway host
  ([`mainnet.vars`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/tests/fixtures/characterisation/mainnet.vars#L6)),
  so `WalletQuery` would need its own backend alias and operator policy.
  Reopen if a supported wallet needs native `WalletQuery` through OHTTP.
- Decision 1, key placement: Judgment. Keeping private keys at the gateway
  limits where they are held. Reopen if no independent gateway can front
  Zinder for a supported wallet.
- Decisions 1, 6, and 7: External constraint. RFC 9458 defines the
  relay/gateway trust boundary and permits a time-windowed replay register.
  RFC 9180 defines the HPKE algorithms and RFC 9292 defines the message
  encoding.
  [RFC 9458 §6.5.1](https://www.rfc-editor.org/rfc/rfc9458.html#section-6.5.1),
  [RFC 9180](https://www.rfc-editor.org/rfc/rfc9180.html),
  [RFC 9292](https://www.rfc-editor.org/rfc/rfc9292.html).
- Decision 2: External constraint. The gateway sends
  `grpc-accept-encoding: identity`, fails `GetLatestBlock` on a compressed
  answer, and bounds calls at 10 seconds for unary calls, 20 seconds of
  stream idle, and 80 seconds in total
  ([`gateway/src/lwd.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/lwd.rs#L148-L166),
  [`gateway/CONFIG.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md?plain=1#L697-L701)).
  The ZODL Android client sends `grpc-accept-encoding: identity` and
  `grpc-timeout`, and it fails a call whose response names another encoding
  with `INTERNAL`
  ([`OhttpManagedChannel.kt`](https://github.com/zodl-inc/zodl-android-wallet-sdk/blob/cd47af193101e32f2222eebd6382787b7ccd6e4e/lightwallet-client-lib/src/main/java/co/electriccoin/lightwallet/client/internal/OhttpManagedChannel.kt#L263-L277),
  [`L426-L439`](https://github.com/zodl-inc/zodl-android-wallet-sdk/blob/cd47af193101e32f2222eebd6382787b7ccd6e4e/lightwallet-client-lib/src/main/java/co/electriccoin/lightwallet/client/internal/OhttpManagedChannel.kt#L426-L439)).
  The gateway's chain follower compares the `GetLatestBlock` hash with
  stored `CompactBlock` hashes by exact bytes
  ([`gateway/src/chain.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/chain.rs#L1668-L1680)),
  and it can hedge a read to another backend instance
  ([`gateway/src/lwd_endpoints.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/lwd_endpoints.rs#L17-L70)).
  Zinder compresses a response only when the request lists a compression
  encoding, applies `grpc-timeout` on every public listener, and sends a
  range response's headers within the tip wait plus the 10-second slot wait
  ([`GetBlockRange`](../reference/lightwalletd-compatibility.md#getblockrange-and-getblockrangenullifiers)).
  The [Mainnet range results](../reference/lightwalletd-compatibility.md#mainnet-range-results)
  show that some dense ranges exceed the sealed byte limit before a
  deadline expires. The client stops reading, so the time to complete the
  stream remains unknown. Reopen the deadlines if a response below the
  sealed byte target misses either deadline.
- Decision 3: Judgment over an external constraint. With connection pooling
  on, every wallet behind the gateway shares a few connections
  ([`gateway/src/lwd.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/lwd.rs#L37-L60)),
  while Zinder keys its range quota and receive-slot fairness on the client
  connection, and its `subnet` key makes the whole gateway one client
  ([Wallet block-range admission](../reference/configuration.md#wallet-block-range-admission)).
  Reopen if one wallet behind a gateway can exhaust the process limits that
  other wallets need despite per-client limits at the relay.
- Decision 4: External constraint. The gateway seals upstream data into
  chunks as it arrives
  ([`gateway/src/chunked_stream.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/chunked_stream.rs#L17-L32),
  [`gateway/src/mempool.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/mempool.rs#L17-L33))
  and refuses a span above its `max_block_range` setting with grpc-status 3
  ([`gateway/src/enforcement.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/enforcement.rs#L119-L169)).
  The client adds 1 MiB for overhead to a 256 MiB body budget. Its size
  check counts sealed bytes before decryption and refuses a response only
  above 269,484,032 bytes
  ([`client/src/outer.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/client/src/outer.rs#L32-L44),
  [`L468-L473`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/client/src/outer.rs#L468-L473)).
  It refuses a response chunk with more than 64 KiB of plaintext
  ([`client/src/chunked.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/client/src/chunked.rs#L50-L57)).
  A 10,000-block Mainnet range from the spam era exceeded 256 MiB, so
  Slipstream requests at most 2,000 blocks per range over OHTTP
  ([`core/src/connector.rs`](https://github.com/zodl-inc/slipstream/blob/245a2d2aa1f2bcd5d932d992eff759ad8efaf248/core/src/connector.rs#L502-L516)).
  The gateway applies `max_upstream_response_bytes` (64 MiB by default)
  to third-party proxy responses. It sets no such byte cap on the
  lightwalletd stream
  ([`gateway/CONFIG.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md?plain=1#L689),
  [`gateway/src/proxy.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/proxy.rs#L1604),
  [`L2223`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/proxy.rs#L2223),
  [`gateway/src/main.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/main.rs#L3103-L3178)).
  Reopen if a range within the span cap reaches the 256 MiB sealed target
  for a wallet that does not split its ranges.
- Decision 5: External constraint. The deployed suite, key path, and signed
  envelope are in
  [`gateway/src/hpke.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/hpke.rs#L17-L23),
  [`gateway/README.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/README.md?plain=1#L112-L130),
  and
  [`gateway/src/signing.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/signing.rs#L29-L41).
  Reopen if a supported wallet expects key configuration from the backend.
- Decision 6: External constraint for the gateway's model and Judgment for
  Zinder's reliance on it. The replay store, its fail-closed rule, write
  replication, and the freshness window are described in
  [`docs/architecture.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/docs/architecture.md?plain=1#L164-L183).
  The write replica wait, `replay_write_wait_replicas` in the `[settings]`
  table of the gateway's host file, is 0 by default, with a 100 ms
  `replay_write_wait_ms` timeout
  ([`gateway/CONFIG.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md?plain=1#L471-L472),
  [`L736-L738`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md?plain=1#L736-L738)).
  With a replica count of 1 and no replay peers, the gateway waits for
  one replica of its security Redis to acknowledge each write's digest.
  If that wait expires, the gateway returns grpc-status 14 without sending
  the write to the backend
  ([`gateway/src/main.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/main.rs#L2758-L2852)).
  `read_routes` decides only which requests count as writes.
  The freshness window is observed but not enforced by default, so an
  Encapsulated Request is executable at most once only within the digest
  window unless the operator enforces it. Zinder answers a repeated
  broadcast with the duplicate outcome
  ([`SendTransaction`](../reference/lightwalletd-compatibility.md#sendtransaction)).
  Reopen if a request replayed through a gateway changes Zinder state beyond
  a duplicate broadcast outcome.
- Decision 7: Judgment. ZIP 318 describes an adversary that compromises the
  light-wallet server and correlates a user's synchronization, attached to a
  public IP address, with the wallet's choices
  ([`zip-0318.md`](https://github.com/zcash/zips/blob/a389d2a7e6054b366d31db9362c8f04ca525daa5/zips/zip-0318.md?plain=1#L568-L576)),
  and it lets a wallet broadcast through a server it does not sync from
  ([`L884-L891`](https://github.com/zcash/zips/blob/a389d2a7e6054b366d31db9362c8f04ca525daa5/zips/zip-0318.md?plain=1#L884-L891)).
  ZIP 307 requires that block streaming leak no per-address interest
  ([`zip-0307.rst`](https://github.com/zcash/zips/blob/a389d2a7e6054b366d31db9362c8f04ca525daa5/zips/zip-0307.rst?plain=1#L65-L69)).
  librustzcash plans uniformly sized, randomly ordered scan ranges to hide
  request shape
  ([librustzcash#1737](https://github.com/zcash/librustzcash/issues/1737)),
  which an `info` log of request heights would undo. No ZIP states a server
  logging rule. Listener tests capture every event, span, and metric of the
  listener's threads, including a `wallet_rpc_completed` event for every
  call, while a client drives the `CompactTxStreamer` methods and the
  transparent and transaction `WalletQuery` methods, and a
  `SendTransaction` sent alone on a new connection reaches the node. Reopen
  if abuse handling needs per-client request logs; that need belongs at the
  relay.
- Decision 8: Judgment. A gateway with its own contract would serve no
  deployed client. `zodl-ohttp-client` 2.6.0 is the client the Android,
  iOS, and Slipstream profiles share
  ([`client/Cargo.toml`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/client/Cargo.toml#L2-L3)).
  The gateway limits Encapsulated Request bodies to 10 MiB
  ([`gateway/CONFIG.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md),
  Encapsulated Request limits), the shared client crate pads requests to
  fixed size classes
  ([`docs/architecture.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/docs/architecture.md?plain=1#L322-L331)),
  and Slipstream refuses plaintext chunks above 64 KiB
  ([`core/CHANGELOG.md`](https://github.com/zodl-inc/slipstream/blob/245a2d2aa1f2bcd5d932d992eff759ad8efaf248/core/CHANGELOG.md),
  0.5.0). Reopen if a supported wallet ships a different OHTTP client.

## Consequences

- Operators reach ZODL wallets over OHTTP by running Zinder as the backend
  of a gateway operator's deployment, not by running OHTTP themselves.
  Privacy relies on the relay and gateway remaining independent.
- The gateway sees query contents. A private lookup can compose with a
  [PIR sidecar](0026-private-information-retrieval-sidecar-boundary.md).
- Native Zinder facts, such as chain epochs, `ErrorInfo` reasons, resume
  tokens, and capabilities, do not reach wallets on this route.
- The compatibility listener's [unary response budget](../reference/lightwalletd-compatibility.md#rpc-wait-budgets)
  leaves time to return retryable refusals before the gateway's unary deadline.
- Operators name the gateway in `compat.range_admission.trusted_aggregator_cidrs`
  under [ADR-0007](0007-node-failure-recovery-and-transport-policy.md)
  decision 10, because neither the per-connection nor the `subnet` key fits a
  pooling gateway.
  [Serve wallets behind an Oblivious HTTP gateway](../runbooks/oblivious-http-gateway.md)
  applies the profile.
- The deployed gateway treats blocks 100 or more below its tip as final and
  keeps them across backend changes, while Zinder serves replacements up to
  its [1,000-block reorg window](0010-reorg-window-and-displaced-blocks.md).
  A reorg deeper than 99 blocks leaves the gateway serving displaced blocks.
  An operator who puts Zinder behind an existing gateway clears that cache
  tier or confirms that Zinder's compact blocks match the previous backend's
  at final heights.
- The deployed clients support Mainnet and Testnet only, so Regtest
  qualification drives the gateway with its own end-to-end client.
- Gateway traffic arrives from few peers at the gateway's concurrency
  (128 calls in flight per gateway process by default). Operators size
  Zinder's process-wide listener limits for it.
- OHTTP protects only wallets that ship an OHTTP client. Wallets that route
  their gRPC channel through Tor or Nym, such as Zkool, gain nothing from
  this route, so Zinder makes no OHTTP privacy claim for them.
- The deployed gateway and client crates are licensed AGPL-3.0-only, while
  Zinder is MIT-licensed. A Zinder-built gateway interoperates with them
  through the protocol and does not reuse their code.

## Alternatives rejected

- **Decapsulate OHTTP in `bin/zinder`.** It would put HPKE keys and an
  additional public listener in the canonical serving binary.
- **Build a Zinder gateway with its own contract.** A gateway in front of
  gRPC-Web, limited to unary calls, with its own key path and suites, would
  serve no deployed client. ZODL wallets would still reach Zinder only
  through their own gateway.
- **Refuse server streams at the gateway.** Block ranges, subtree roots, and
  mempool updates are streams, so wallets whose only route is the gateway
  could not sync.
- **Rate-limit on client addresses at the gateway, or forward them to
  Zinder.** Either would recreate the identity link that the independent
  relay removes.

## Revision history

- 2026-12-14. The evidence for decision 2 distinguishes the client byte
  limit from the upstream deadlines and links to the measured configurations.
- 2026-12-13. Decisions 4 and 8 distinguish the 256 MiB qualification
  target from the client's 257 MiB sealed limit. Decision 6 records when
  the gateway waits for a replay replica to acknowledge a write.
- 2026-12-02. Decision 7 names the listeners it covers, the three sources of
  a client address, and the request parameters that stay below `info` and
  out of metric labels. Its evidence cites ZIP 307, ZIP 318's broadcast
  separation, and the listener tests that enforce it.
- 2026-11-30. The consequences name the trusted-aggregator setting that
  admits the gateway under decision 3.
- 2026-11-29. Decision 1 recognizes third-party lightwalletd-gRPC gateways,
  with `zodl-ohttp` as the deployed example, as the supported route.
  Decisions 2 and 3 define Zinder's role as a qualified backend. Decision 4
  allows bounded server streams over chunked OHTTP. Decisions 5 and 6 defer
  key publication and replay protection to the gateway. Decision 7 adds the
  request-privacy logging rule, and decision 8 sets interoperability, size
  limits included, for any Zinder-built gateway. The consequences record
  that OHTTP is no privacy claim for Tor and Nym clients and that the
  deployed gateway's AGPL-3.0 code stays out of the MIT-licensed Zinder.

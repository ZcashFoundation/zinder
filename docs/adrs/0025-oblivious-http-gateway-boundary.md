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
   that speaks lightwalletd gRPC, with `zinder-lightwalletd` as the
   gateway's backend. `zodl-ohttp` is the deployed example. `bin/zinder`
   holds no HPKE private keys, opens no decapsulation listener, and ships no
   gateway. The route carries `CompactTxStreamer` only; native `ChainIndex` and `WalletIndex`
   and gRPC-Web are not part of it.
2. **Serve the gateway as a qualified backend.** Over a private network, speak cleartext HTTP/2 (h2c), send uncompressed (`identity`) responses with `grpc-status` in trailers, honor `grpc-timeout`, meet the gateway's 10 s unary / 20 s idle / 80 s total qualification targets, and return byte-identical `GetLatestBlock` and `CompactBlock.hash` values at the same tip across readers. Method-specific deadline exceptions live in [Use Zinder behind an OHTTP gateway](../runbooks/oblivious-http-gateway.md#stay-inside-the-gateways-deadlines).
3. **Admit the gateway as one aggregator peer.** Every wallet behind a
   gateway arrives from the gateway's address, often over connections the
   gateway pools. A listener that serves a gateway applies only process-wide
   limits to that peer instead of per-client quotas, and the relay owns
   per-client limits. The gateway sends no client address and Zinder asks for
   none, because forwarding one would recreate the link the relay removes.
   [ADR-0007](0007-node-failure-recovery-and-transport-policy.md) decision 10
   owns the listener mechanism.
4. **Bound server streams over chunked OHTTP.** The gateway enforces its range-span cap (10,000 blocks in `zodl-ohttp`; ZODL clients halve and retry). Qualify only sealed responses below 256 MiB (`zodl-ohttp-client` 2.6.0 allows up to 269,484,032 sealed bytes and 64 KiB plaintext chunks), sizing wallet ranges for sealing overhead. `GetMempoolStream` runs as a long poll ended by the gateway's silence bounds or a new block. See [OHTTP gateway profile](../reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway).
5. **Leave key publication and HPKE suites to the gateway.** Wallets obtain
   key configurations from the gateway in use, and Zinder publishes none.
   `GetLightdInfo` and `ServerInfo` carry no HPKE key configuration. The
   deployed gateway serves `application/ohttp-keys` at `GET /ohttp-configs`
   with `max-age` 300, alongside an Ed25519-signed envelope that clients pin.
   It uses `DHKEM(X25519, HKDF-SHA256)`, `HKDF-SHA256`, and `AES-128-GCM`.
6. **Leave replay protection to the gateway.** The gateway stores Encapsulated Request digests for its replay window (600 s in `zodl-ohttp`), fails closed when that store is unavailable, never hedges or resends writes (`SendTransaction`), and keeps optional write-replication and freshness settings in its own config ([Classify read-only methods](../runbooks/oblivious-http-gateway.md#classify-read-only-methods-at-the-gateway)). Zinder keeps no replay state; every read is side-effect-free and duplicate broadcasts return the duplicate outcome.
7. **Keep request parameters apart from client addresses in logs.** Public listeners (`query`, `lightwalletd`, and `explorer-query`) never log or retain a client address together with request parameters, for direct clients or gateway peers. [Client addresses and request parameters](../architecture/service-operations.md#client-addresses-and-request-parameters) defines how listeners enforce this rule.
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
  so `ChainIndex` and `WalletIndex` would need their own backend alias and operator policy.
  Reopen if a supported wallet needs native `ChainIndex` or `WalletIndex` through OHTTP.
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
  Some dense Mainnet ranges exceed the sealed byte limit before a
  deadline expires ([OHTTP gateway profile](../reference/lightwalletd-compatibility.md#behind-an-oblivious-http-gateway)). The client stops reading, so the time to complete the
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
- Decision 6: External constraint for the gateway model; judgment for Zinder's reliance on it. The replay store fails closed, `replay_write_wait_replicas` defaults to 0 (`replay_write_wait_ms` = 100 ms; see [Classify read-only methods](../runbooks/oblivious-http-gateway.md#classify-read-only-methods-at-the-gateway)), freshness is observed rather than enforced by default, and repeated broadcasts return the duplicate outcome ([`SendTransaction`](../reference/lightwalletd-compatibility.md#sendtransaction)). Citations: [`docs/architecture.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/docs/architecture.md?plain=1#L164-L183), [`gateway/CONFIG.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md?plain=1#L471-L472), [`gateway/src/main.rs`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/src/main.rs#L2758-L2852). Reopen if a replayed request changes Zinder state beyond a duplicate broadcast outcome.
- Decision 7: Judgment informed by [ZIP 318](https://github.com/zcash/zips/blob/a389d2a7e6054b366d31db9362c8f04ca525daa5/zips/zip-0318.md?plain=1#L568-L576), [ZIP 307](https://github.com/zcash/zips/blob/a389d2a7e6054b366d31db9362c8f04ca525daa5/zips/zip-0307.rst?plain=1#L65-L69), and [librustzcash#1737](https://github.com/zcash/librustzcash/issues/1737) (no ZIP states a server logging rule). Reopen if abuse handling needs per-client request logs; that belongs at the relay.
- Decision 8: Judgment. `zodl-ohttp-client` 2.6.0 is shared across Android, iOS, and Slipstream ([`client/Cargo.toml`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/client/Cargo.toml#L2-L3)), with a 10 MiB padded request cap and 64 KiB plaintext response chunks ([`gateway/CONFIG.md`](https://github.com/zodl-inc/zodl-ohttp/blob/ecf9134b2db8178837fa82f246833d2191b82219/gateway/CONFIG.md), [`core/CHANGELOG.md`](https://github.com/zodl-inc/slipstream/blob/245a2d2aa1f2bcd5d932d992eff759ad8efaf248/core/CHANGELOG.md)). Reopen if a supported wallet ships a different OHTTP client.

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
- Operators name the gateway in `lightwalletd.range_admission.trusted_aggregator_cidrs`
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

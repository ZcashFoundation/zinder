# ADR-0019: Run the Explorer as an optional runtime over canonical data

Status: Accepted

## Context

Block explorers, dashboards, and analytics need reads that wallets do not,
such as spenders, fee and value-pool history, search, and time ranges. In the
wallet runtime, every wallet deployment would carry their storage and replay
cost.

Explorer responses also combine several independent kinds of freshness: the
canonical chain epoch, how far the materialized views have replayed, what the
node reports, and the mempool snapshot. One "current height" number cannot
tell "caught up" from "unknown".

Search takes free-form input, including shielded addresses and viewing keys.
An empty result for a shielded address would wrongly suggest it has no
history, when its history is private by protocol design.

Block header times can repeat and can go backwards. A height-ordered scan
cannot prove that every block in a wall-clock interval was included.

## Decision

1. **The Explorer is its own optional runtime enabled cleanly by the `explorer` preset.** The `explorer-query` role serves `ExplorerQuery` from the `zinder-explorer-query` package, and pairs with the `cipherscan` role when `zinder serve --preset explorer` runs. The `explorer-materializer` role writes the views, and its entry point is in the `zinder-explorer-views` package ([ADR-0020](0020-materialized-views.md)). Each role's configuration section and `ZINDER_*` variables take the role's name ([ADR-0027](0027-plugin-architecture.md) decision 16), and the `explorer.*` capabilities keep the product name. The view types keep `MaterializedView*` names, because they describe a pattern rather than this product.
2. **Canonical data is the only authority.** The `explorer-query` role reads core block, transaction, commitment-root, and displaced-block facts directly from its read-only canonical secondary (`RocksDbCanonicalSecondary`), composes wallet reads through `WalletIndex`, and reads optional materialized views, written by the `explorer-materializer` role in the deployments [ADR-0023](0023-deployment-profiles.md) composes, for search, fee distributions, value-pool flows, and rankings. Its own node use is limited to parsing transaction bytes. Its freshness comes from the writer's attestation, not from its own node observation. It never follows the chain itself and never falls back to the node when a canonical fact is missing. A view that needs a new fact extends the node and canonical boundaries first.
3. **Every response states its freshness on independent axes.** A shared
   `ChainView` carries the chain epoch, the views' materialized tip, view
   replay health, and the same writer-attested `ChainFreshness` and coverage
   as `ChainIndex` responses ([ADR-0027](0027-plugin-architecture.md)
   decisions 8 and 10). `ChainFreshness` includes the node's committed and
   estimated heights. An absent axis means unknown or not
   applicable, never "at tip". All axes come from the same pinned snapshots
   as the response data. `ExplorerFreshness` adds the mempool snapshot age,
   the capability that produced the response, and a typed list of fields that
   could not be filled. Zero is never used to mean absent.
4. **Missing optional data degrades the response, not the request.** When a
   view's coverage does not reach the response's tip, the handler leaves the
   affected field empty and names it in the unavailable list. A request
   that cannot be answered without a dependency the deployment lacks fails
   with a typed reason from the
   [error vocabulary](../reference/error-vocabulary.md).
5. **Search returns typed candidates and refuses private inputs.** Each
   candidate names its kind: block, transaction, transparent address, TEX
   address, unified address, shielded address, viewing key, or unclassified.
   Shielded addresses, viewing keys, and shielded receivers inside a unified
   address get a successful, typed `NotPubliclyIndexable` answer. The
   classifier never opens storage for those inputs and never echoes a viewing
   key. A TEX address is shown with its transparent form, which has public
   history.
6. **Time-range reads are indexed by time, height, and hash.** A view keeps
   one row per canonical block under that key, so equal and out-of-order
   timestamps are handled without special cases. Completeness is proved by
   coverage over heights, not by assuming timestamps increase. A continuation
   cursor binds the request bounds, the admitted epoch, and the view's
   revision and tip height and hash. A later page fails with
   `FAILED_PRECONDITION` when any of them changed, an ordinary append
   included, and the client restarts the scan from a first page. Keeping
   cursors valid across changes that cannot alter a page's results is
   planned in [#817](https://github.com/ZcashFoundation/zinder/issues/817).
7. **Product labels stay in adapters.** Zinder exposes canonical payout
   facts and exact fees. A product adapter maps them to labels such as mining
   pool names.

Methods, capabilities, and response fields are described in
[Explorer plane](../architecture/explorer-plane.md).

## Evidence

- Decision 1, role and package names: judgment. The Explorer runs two roles with different failure scopes, so each needs its own name in the role table. The views have no user other than the Explorer, so they share its package, while their types keep the pattern's name. A second product that needs the view pattern reopens the package name.
- Decisions 2 and 3, writer-attested freshness: judgment. The writer
  observes the node and confirms the tip it commits, so its attestation tells
  a quiet chain from a stalled one. A separate node observation by the
  Explorer could disagree with the chain the response serves.
  [ADR-0027](0027-plugin-architecture.md#evidence) gives the evidence for
  decision 8 there.

## Consequences

- Wallet deployments do not run the Explorer or its view store.
- Every block-derived Explorer view can be rebuilt from canonical history.
  Event-derived views keep only what their event retention allows
  ([ADR-0020](0020-materialized-views.md)). A new fact that
  canonical storage lacks needs a canonical schema change first.
- Clients can tell privacy refusals, incomplete source facts, unsupported
  parsing, and lag apart without reading message text.
- Search needs no view store and no search index.
- A time-range scan never mixes view states: any view change between pages,
  an append included, fails the next page closed, so a long scan over a
  moving tip restarts until #817 lands.

## Alternatives rejected

- **Let the Explorer read the node for missing facts.** Its answers would
  mix chain views and stop being reproducible from canonical data.
- **Name the view types after the Explorer.** Another consumer of the
  pattern would inherit a product name it does not own.
- **A single height or lag number for freshness.** It cannot distinguish
  canonical visibility, node progress, and view coverage, or tell absent
  from zero.
- **Empty results or gRPC errors for shielded search inputs.** An empty
  result implies no history. An error breaks the response shape for a valid
  answer.
- **A persisted search index.** Classification is local and point lookups
  already use canonical indexes.
- **Height-ordered scans for time ranges.** They cannot prove completeness
  when header times repeat or go backwards.

## Revision history

- 2026-12-13. Decisions 1 and 2 name the `explorer-query` and `explorer-materializer` roles, the `zinder-explorer-query` and `zinder-explorer-views` packages, and `WalletIndex`, following [ADR-0027](0027-plugin-architecture.md) decision 16.
- 2026-12-13. Decisions 2 and 3 take Explorer freshness from the writer-attested `ChainFreshness` and coverage of [ADR-0027](0027-plugin-architecture.md) instead of the Explorer's own node observation, and name the materialized tip.
- 2026-11-29. Decision 2 names `zinder-materializer` as the view writer and links its enablement to ADR-0023. Decision 6 states the continuation rule the Explorer implements and links the planned paging contract. The consequences scope rebuildability to block-derived views.

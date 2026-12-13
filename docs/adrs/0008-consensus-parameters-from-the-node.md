# ADR-0008: Take network-upgrade activations from the node and let the writer admit them

Status: Accepted

## Context

Zinder needs each network's upgrade activations: the height where each network upgrade activates, the consensus branch id active at a height, and the upgrade's name. Ingest needs them to parse blocks. `WalletQuery` reports the branch id of a mined transaction, and `GetLightdInfo` reports the active branch and the next upgrade to every lightwalletd client.

Mainnet and Testnet activations are compiled into `zebra-chain`, but Regtest and custom test networks take theirs from the node operator's configuration. A library default can disagree silently with the node, and every consumer that keeps its own copy can drift from the others.

The table also changes over time. A node release can announce a future upgrade, as Zebra 7.0.0 did when it added NU7. Rebuilding canonical and wallet history for an upgrade that has not activated is not acceptable. A change to an activation at or below the stored tip is different: the stored blocks were parsed under that activation, so a changed table would reinterpret stored history.

## Decision

1. **The running node is the source of truth for activations on every network**, Mainnet and Testnet included. Zinder reads the table from the node's `getblockchaininfo.upgrades` and carries upgrade names verbatim, so a new upgrade needs no Zinder code change. Activation names, heights, and consensus branch ids come only from the node, and production code never consults library-default activation constants for them. Per-upgrade consensus parameters that the node's table does not carry, such as target block spacing, the default expiry delta, and the block size limit, come from the pinned `zebra-chain` cohort and change only with a cohort bump. Code looks them up for the upgrade active at a height and never writes a duration as a fixed block count, so a spacing change such as NU7's needs only the cohort bump that brings it.
2. **Only the canonical writer admits the table.** At startup, ingest fetches the table and verifies that the node's genesis block matches the configured network before it admits the endpoint. Only the writer admits schedule revisions. A reader that verifies a node endpoint for broadcast or node-backed reads also reads that node's table, only to compare it with the admitted schedule.
3. **Consumers receive the table when they are built.** No component falls back to the pre-Overwinter branch id when the table is missing. A misconfigured component refuses to start instead of reporting branch id 0 forever.
4. **The writer admits each new table as a revision.** The table fingerprinted at construction stays immutable. The first READY publication includes schedule revision 1 from that table. When ingest opens a READY store, or when a running writer on `[node]` observes a changed table on its 30-second refresh, it compares the node's table with the store:
   - The node's table must equal the admitted table at or below the visible tip. A table that changes only entries above the tip becomes the next revision, and an identical table adds none.
   - Any other table is refused, and the store is left unchanged. At startup, a refusal fails closed; while following, the writer logs `canonical_activation_schedule_runtime_admission_refused` once per refused table at or above that tip height and keeps its admitted schedule so an active writer does not turn a stale table or an undecodable fork into an immediate outage.

   The revision and the store's control record are written in one synced batch (or one fenced PostgreSQL write transaction), so a crash leaves either the old or the new revision.
5. **Only `[node]` can bring a new table.** Ingest admits a table at store open or at runtime only from `[node]` (position 0). Every fallback endpoint must advertise exactly the table the store currently follows, names included, to start ingest or to take over during a failover ([ADR-0007](0007-node-failure-recovery-and-transport-policy.md)). When `[node]` brings a new revision at runtime, the writer updates its standby monitor immediately so upgraded fallbacks become eligible and un-upgraded fallbacks are disqualified without a restart.
6. **Readers adopt the writer's revision.** Query, compatibility, and the projector read the table the writer admitted from the store and need no node for it. The Explorer and the Cipherscan adapter read it through the wallet query. A reader that broadcasts transactions checks its node's table against the admitted revision before the first transaction reaches that node.
7. **A network has one genesis block.** Custom activation heights are supported. A test network with its own genesis block is not, and ingest refuses a node whose block 0 differs from the configured network's.
8. **A running writer reads the node's current table on a cadence to admit future-only revisions and to hold below an upgrade it cannot decode.** Before it reads a block, ingest finds the lowest height at which its admitted table, or the node's current table, activates a consensus branch this release does not decode, and it reads, prepares, and commits nothing at or above that height. It reads the node's table when it starts following and again every 30 seconds; a failed read keeps the table read before. When `[node]` returns a table that differs from the admitted schedule, ingest attempts to admit it under decision 4 before committing further blocks, swapping the follower's active table and updating the standby monitor on success. A decoder refusal of a consensus branch or a transaction version newer than this release supports also holds the writer, but only if a table activates, at the block's height, a consensus branch this release does not decode, and a refused branch is that same branch. A refusal of version 7 under a version group ID, with a bundle, or with a post-quantum output format and scheme this release does not decode, a draft of ZIP 248, holds the writer when the table activates a branch that admits version 7; no table names that hold, so ingest reads the held block again on each recheck. Ingest checks the admitted table first and reads the node's current table again when the admitted one does not explain the refusal. A hold ends only when ingest commits a block at or above the held height, or when the admitted table and a node table read in this run no longer activate an undecodable branch at or below it. Decisions 4 and 5 govern admission.

[Chain ingestion](../architecture/chain-ingestion.md) describes startup checks and admission, and [Upgrading the node](../runbooks/upgrading-the-node.md) describes the operator procedure.

## Evidence

- Decision 2: judgment. One admitting writer gives every reader one schedule identity, as the alternatives explain. A reader uses a node's own table only to refuse an endpoint that disagrees with the admitted schedule. The revision corrects the order of ingest's startup checks to match the code.
- Decision 8: the decoder's refusal alone cannot tell a new upgrade from a damaged block, because a damaged header or transaction can name an unknown branch or version too. The node has validated the block under the upgrade its table activates, so a table that activates an undecodable branch at that height explains the refusal. The node can announce an upgrade after ingest admitted its table, as a node release did for NU7, so the admitted table alone would miss it. Holding on the tables before any fetch keeps the writer from depending on how a decoder fails on a format it does not know.

## Consequences

- A node release that announces a future upgrade is admitted at runtime on `[node]` within 30 seconds without an ingest restart or a rebuild, and readers observe the new revision on their next store refresh.
- A table that changes an activation the store has crossed fails closed at startup without modifying the store, and is refused with a warning if observed at runtime.
- A fork that keeps a network's genesis block is identified as that network. Above the store's tip its table cannot be told from a node release that announces an upgrade, so a fork needs its own store ([Supported networks](../architecture/chain-ingestion.md#supported-networks)).
- Regtest operators can move activations above the stored tip in their node configuration without rebuilding or restarting ingest.
- When `[node]` admits a new revision at runtime, standby evaluations are cleared and re-checked against the new schedule immediately so upgraded fallbacks become eligible and un-upgraded fallbacks cannot take over.
- A node that activates an upgrade this release cannot decode holds ingest below the upgrade instead of stopping it. Serving the upgrade needs a restart on a release that decodes it, which admits the table under decision 4.
- A refusal that no table explains still stops ingest, so a damaged block below every undecodable activation is never mistaken for an upgrade. At or above such an activation ingest reads no blocks, so it cannot tell a damaged block in the newer format from a valid one, and either holds the writer.
- A node outage does not lift a hold, because only a commit at or above the held height or a table read that no longer reaches it ends one.
- Writer status, owner checkpoints, and state bundles carry one schedule identity.
- After an operator upgrades nodes to announce a new upgrade, every endpoint in the node list must run a release with the same table before fallbacks can take over again.
## Alternatives rejected

- **Hardcoded per-network tables.** They cannot cover Regtest or custom test networks, and they disagree silently with an operator's node.
- **Requiring the node's table to equal the construction table.** Every node release that announces a future upgrade would make every existing store refuse to start.
- **Rewriting the construction fingerprint.** The construction manifest binds that fingerprint, so the store would stop matching the manifest it was published with. A separate revision journal keeps construction identity fixed.
- **Letting each reader accept its own node's table.** Readers attached to different nodes could serve different future activations, and checkpoints would have no single schedule identity.
- **Comparing switch targets without upgrade names.** Admission at store open compares names, so a restart could refuse an endpoint that the running writer had accepted. One plain-equality rule keeps startup and switching consistent.

## Revision history

- 2026-12-13. Decisions 4, 5, and 8 allow a running canonical writer on `[node]` to admit future-only schedule revisions on its 30-second node-table refresh, updating the follower and standby monitor without a restart, while logging and keeping the admitted schedule if a runtime table conflicts at or below the tip.
- 2026-12-13. Consequences state that a fork sharing a network's genesis block needs its own store.
- 2026-12-11. Decision 1 separates the parameters the node supplies from those the pinned `zebra-chain` cohort supplies, and forbids durations written as fixed block counts. Decision 6 adds the Cipherscan adapter as a wallet-query reader of the table.
- 2026-12-08. Decision 8 holds the writer below a version 7 transaction in a ZIP 248 draft this release does not decode, named by its version group ID, bundle, or post-quantum output format and scheme, where the table activates a branch that admits version 7.
- 2026-12-06. Decision 8 lets a running writer read the node's current table, on a cadence and on a decoder refusal, to hold below an upgrade it cannot decode before it fetches a block of it, and ends a hold only on a commit past it or a table that no longer reaches it.
- 2026-11-24. Decisions 4 and 6 bind schedule revision 1 to the READY publication.

- 2026-11-23. Decision 2 says readers read a node's table only to verify an endpoint.
- 2026-11-23. Decision 2 orders ingest's table fetch and genesis check before endpoint admission.
- 2026-11-23. Evidence records what decision 2 rests on.

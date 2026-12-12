-- The migration login owns the schema. Runtime logins inherit one group.
DO $roles$
DECLARE
    runtime_role text;
BEGIN
    FOREACH runtime_role IN ARRAY ARRAY['zinder_reader', 'zinder_writer'] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = runtime_role) THEN
            BEGIN
                EXECUTE format('CREATE ROLE %I NOLOGIN', runtime_role);
            EXCEPTION WHEN duplicate_object OR unique_violation THEN
                -- Another database can commit the same cluster role during our insert.
                IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = runtime_role) THEN
                    RAISE;
                END IF;
            END;
        END IF;
    END LOOP;
END
$roles$;

CREATE TABLE @schema@.schema_migrations (
    version INT4 PRIMARY KEY CHECK (version > 0),
    checksum BYTEA NOT NULL CHECK (octet_length(checksum) = 32),
    backfill_cursor BYTEA,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE @schema@.store_metadata (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    canonical_identity TEXT NOT NULL,
    store_identity TEXT NOT NULL DEFAULT 'canonical',
    schema_version INT4 NOT NULL DEFAULT 1,
    compat_floor INT4 NOT NULL DEFAULT 1,
    migration_journal BYTEA,
    network TEXT NOT NULL,
    raw_blob_retention TEXT NOT NULL,
    reorg_window_blocks INT4 NOT NULL,
    history_first_height INT8 NOT NULL,
    history_predecessor_height INT8 NOT NULL,
    history_predecessor_hash BYTEA NOT NULL,
    history_predecessor_timestamp INT8 NOT NULL,
    history_predecessor_seed BYTEA NOT NULL,
    history_predecessor_digest BYTEA NOT NULL,
    construction_manifest_version INT4 NOT NULL,
    construction_manifest_sha256 BYTEA NOT NULL,
    cursor_auth_key BYTEA NOT NULL,
    activation_schedule_json TEXT NULL,
    segment_blocks INT4 NOT NULL,
    ready BOOLEAN NOT NULL,
    visible_epoch_id INT8 NOT NULL,
    visible_tip_height INT8 NOT NULL,
    visible_tip_hash BYTEA NOT NULL,
    visible_tip_time INT8 NOT NULL,
    visible_tip_commitment_sizes BYTEA NOT NULL,
    visible_tip_frontiers BYTEA NOT NULL,
    visible_event_sequence INT8 NOT NULL,
    settled_tip_height INT8 NOT NULL,
    settled_tip_hash BYTEA NOT NULL,
    sequence_digest_version INT4 NOT NULL,
    sequence_block_count INT8 NOT NULL,
    sequence_digest BYTEA NOT NULL,
    oldest_retained_event_sequence INT8 NOT NULL,
    epoch_created_at_ms INT8 NOT NULL,
    visible_tip_published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE @schema@.canonical_writer_fence (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    owner_id TEXT NOT NULL,
    instance_id UUID NOT NULL DEFAULT pg_catalog.gen_random_uuid(),
    lease_term INT8 NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    fenced_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE @schema@.chain_epoch (
    epoch_id INT8 PRIMARY KEY,
    visible_tip_height INT8 NOT NULL,
    visible_tip_hash BYTEA NOT NULL,
    settled_tip_height INT8 NOT NULL,
    settled_tip_hash BYTEA NOT NULL,
    event_sequence INT8 NOT NULL,
    created_at_ms INT8 NOT NULL,
    visible_tip_frontiers BYTEA NOT NULL
);

CREATE TABLE @schema@.settled_segment_catalog (
    start_height INT8 PRIMARY KEY,
    end_height INT8 NOT NULL UNIQUE,
    end_hash BYTEA NOT NULL,
    segment_blocks INT4 NOT NULL,
    modules_mask INT4 NOT NULL,
    shielded_content_sha256 BYTEA NOT NULL,
    shielded_file_sha256 BYTEA NOT NULL,
    shielded_index_sha256 BYTEA NOT NULL,
    shielded_byte_len INT8 NOT NULL,
    supplement_content_sha256 BYTEA NULL,
    supplement_file_sha256 BYTEA NULL,
    supplement_index_sha256 BYTEA NULL,
    supplement_byte_len INT8 NULL,
    raw_block_content_sha256 BYTEA NULL,
    raw_block_file_sha256 BYTEA NULL,
    raw_block_index_sha256 BYTEA NULL,
    raw_block_byte_len INT8 NULL,
    end_sequence_digest_version INT4 NOT NULL,
    end_sequence_block_count INT8 NOT NULL,
    end_sequence_digest BYTEA NOT NULL
);

CREATE TABLE @schema@.block_header (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL UNIQUE,
    previous_block_hash BYTEA NOT NULL,
    block_time INT8 NOT NULL,
    header_bytes BYTEA NOT NULL
);

CREATE TABLE @schema@.live_tail_block (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL,
    previous_block_hash BYTEA NOT NULL,
    compact_block_bytes BYTEA NOT NULL,
    compact_block_proto BYTEA NOT NULL,
    canonical_replay_bytes BYTEA NOT NULL,
    raw_block_bytes BYTEA NULL,
    raw_tx_slices_bytes BYTEA NULL
);

ALTER TABLE @schema@.live_tail_block ALTER COLUMN raw_block_bytes SET STORAGE EXTERNAL;

CREATE TABLE @schema@.transaction_location (
    transaction_id BYTEA PRIMARY KEY,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    tx_index INT4 NOT NULL,
    is_coinbase BOOLEAN NOT NULL,
    raw_offset INT8 NOT NULL,
    raw_len INT8 NOT NULL,
    serialized_digest BYTEA NULL
);

CREATE INDEX idx_transaction_location_height
    ON @schema@.transaction_location (block_height);

CREATE TABLE @schema@.subtree_root (
    protocol INT2 NOT NULL,
    subtree_index INT4 NOT NULL,
    root_hash BYTEA NOT NULL,
    completing_height INT8 NOT NULL,
    PRIMARY KEY (protocol, subtree_index)
);

CREATE TABLE @schema@.tree_state_checkpoint (
    height INT8 PRIMARY KEY,
    block_hash BYTEA NOT NULL,
    block_time INT8 NOT NULL,
    frontiers_bytes BYTEA NOT NULL
);

CREATE TABLE @schema@.chain_event (
    event_sequence INT8 PRIMARY KEY,
    event_kind INT2 NOT NULL,
    epoch_id INT8 NOT NULL,
    payload_bytes BYTEA NOT NULL
);

CREATE TABLE @schema@.displaced_block (
    displacement_event_sequence INT8 NOT NULL,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    summary_payload BYTEA NOT NULL,
    detail_payload BYTEA NOT NULL,
    PRIMARY KEY (displacement_event_sequence, block_height, block_hash)
);

CREATE INDEX idx_displaced_block_hash
    ON @schema@.displaced_block (block_hash, displacement_event_sequence DESC);

CREATE TABLE @schema@.displaced_root (
    final_root_bytes BYTEA NOT NULL,
    protocol INT2 NOT NULL,
    displacement_event_sequence INT8 NOT NULL,
    block_height INT8 NOT NULL,
    block_hash BYTEA NOT NULL,
    PRIMARY KEY (final_root_bytes, protocol, displacement_event_sequence, block_height, block_hash)
);

CREATE TABLE @schema@.mempool_writer_state (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    writer_term INT8 NOT NULL,
    writer_identity TEXT NOT NULL,
    snapshot_epoch INT8 NOT NULL,
    certified_tip_height INT8,
    certified_tip_hash BYTEA,
    certification_lost_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK ((certified_tip_height IS NULL) = (certified_tip_hash IS NULL)),
    latest_sequence INT8 NOT NULL,
    oldest_retained_sequence INT8 NOT NULL,
    heartbeat_expires_at TIMESTAMPTZ NOT NULL,
    network TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE @schema@.mempool_tx (
    transaction_id BYTEA PRIMARY KEY,
    added_sequence INT8 NOT NULL,
    entry_bytes BYTEA NOT NULL
);

CREATE TABLE @schema@.mempool_event (
    event_sequence INT8 PRIMARY KEY,
    envelope_bytes BYTEA NOT NULL
);

CREATE TABLE @schema@.canonical_writer_park (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    undecodable_height INT8 NOT NULL CHECK (undecodable_height BETWEEN 0 AND 4294967295),
    consensus_branch_id INT8 NOT NULL CHECK (consensus_branch_id BETWEEN 0 AND 4294967295),
    transaction_version INT8 NULL CHECK (transaction_version BETWEEN 0 AND 4294967295),
    tip_unconfirmed BOOLEAN NOT NULL,
    lease_term INT8 NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE @schema@.tree_state_verification (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    next_height INT8 NOT NULL CHECK (next_height BETWEEN 0 AND 4294967295),
    damage_site TEXT NULL CHECK (damage_site IN ('row', 'at_or_above', 'unknown')),
    damage_height INT8 NULL CHECK (damage_height BETWEEN 0 AND 4294967295),
    damage_pool TEXT NULL,
    lease_term INT8 NOT NULL,
    revision INT8 NOT NULL CHECK (revision >= 1),
    recorded_at TIMESTAMPTZ NOT NULL,
    CHECK ((damage_height IS NULL) = (damage_site IS NULL OR damage_site = 'unknown')),
    CHECK (damage_pool IS NULL OR damage_site IS NOT NULL)
);

CREATE TABLE @schema@.canonical_standard_fee (
    id SMALLINT PRIMARY KEY CHECK (id = 1),
    standard_fee_zatoshis INT8 NOT NULL CHECK (standard_fee_zatoshis > 0),
    estimator_version INT8 NOT NULL CHECK (estimator_version BETWEEN 0 AND 4294967295),
    epoch_id INT8 NOT NULL,
    tip_height INT8 NOT NULL,
    tip_hash BYTEA NOT NULL,
    lease_term INT8 NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL
);

-- The owner's default privileges can otherwise add rights to the runtime grants.
REVOKE ALL ON SCHEMA @schema@ FROM PUBLIC, zinder_writer, zinder_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA @schema@ FROM PUBLIC, zinder_writer, zinder_reader;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA @schema@ FROM PUBLIC, zinder_writer, zinder_reader;
GRANT USAGE ON SCHEMA @schema@ TO zinder_writer, zinder_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA @schema@ TO zinder_writer, zinder_reader;
GRANT INSERT, UPDATE, DELETE ON
    @schema@.canonical_writer_fence, @schema@.canonical_writer_park,
    @schema@.canonical_standard_fee, @schema@.mempool_writer_state,
    @schema@.mempool_tx, @schema@.mempool_event
    TO zinder_writer;
GRANT INSERT, UPDATE, DELETE, TRUNCATE ON
    @schema@.chain_epoch, @schema@.settled_segment_catalog, @schema@.block_header,
    @schema@.live_tail_block, @schema@.transaction_location, @schema@.subtree_root,
    @schema@.tree_state_checkpoint, @schema@.chain_event, @schema@.displaced_block,
    @schema@.displaced_root, @schema@.tree_state_verification
    TO zinder_writer;
GRANT INSERT (
    id, canonical_identity, network,
    raw_blob_retention, reorg_window_blocks, history_first_height,
    history_predecessor_height, history_predecessor_hash, history_predecessor_timestamp,
    history_predecessor_seed, history_predecessor_digest, construction_manifest_version,
    construction_manifest_sha256, cursor_auth_key, activation_schedule_json,
    segment_blocks, ready, visible_epoch_id,
    visible_tip_height, visible_tip_hash, visible_tip_time,
    visible_tip_commitment_sizes, visible_tip_frontiers, visible_event_sequence,
    settled_tip_height, settled_tip_hash, sequence_digest_version,
    sequence_block_count, sequence_digest, oldest_retained_event_sequence,
    epoch_created_at_ms, visible_tip_published_at, updated_at
), UPDATE (
    canonical_identity, network, raw_blob_retention,
    reorg_window_blocks, history_first_height, history_predecessor_height,
    history_predecessor_hash, history_predecessor_timestamp, history_predecessor_seed,
    history_predecessor_digest, construction_manifest_version, construction_manifest_sha256,
    cursor_auth_key, activation_schedule_json, segment_blocks,
    ready, visible_epoch_id, visible_tip_height,
    visible_tip_hash, visible_tip_time, visible_tip_commitment_sizes,
    visible_tip_frontiers, visible_event_sequence, settled_tip_height,
    settled_tip_hash, sequence_digest_version, sequence_block_count,
    sequence_digest, oldest_retained_event_sequence, epoch_created_at_ms,
    visible_tip_published_at, updated_at
) ON @schema@.store_metadata TO zinder_writer;

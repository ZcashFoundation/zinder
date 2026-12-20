SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;
CREATE SCHEMA @schema@;
SET default_tablespace = '';
SET default_table_access_method = heap;
CREATE TABLE @schema@.block_header (
    height bigint NOT NULL,
    block_hash bytea NOT NULL,
    previous_block_hash bytea NOT NULL,
    block_time bigint NOT NULL,
    header_bytes bytea NOT NULL
);
CREATE TABLE @schema@.block_spent_output (
    height bigint NOT NULL,
    row_bytes bytea NOT NULL
);
CREATE TABLE @schema@.block_spent_output_script (
    height bigint NOT NULL,
    chunk_index integer NOT NULL,
    chunk_bytes bytea NOT NULL,
    CONSTRAINT block_spent_output_script_chunk_index_check CHECK ((chunk_index >= 0))
);
CREATE TABLE @schema@.canonical_standard_fee (
    id smallint NOT NULL,
    standard_fee_zatoshis bigint NOT NULL,
    estimator_version bigint NOT NULL,
    epoch_id bigint NOT NULL,
    tip_height bigint NOT NULL,
    tip_hash bytea NOT NULL,
    lease_term bigint NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    CONSTRAINT canonical_standard_fee_estimator_version_check CHECK (((estimator_version >= 0) AND (estimator_version <= '4294967295'::bigint))),
    CONSTRAINT canonical_standard_fee_id_check CHECK ((id = 1)),
    CONSTRAINT canonical_standard_fee_standard_fee_zatoshis_check CHECK ((standard_fee_zatoshis > 0))
);
CREATE TABLE @schema@.canonical_writer_fence (
    id smallint NOT NULL,
    owner_id text NOT NULL,
    instance_id uuid DEFAULT gen_random_uuid() NOT NULL,
    lease_term bigint NOT NULL,
    lease_expires_at timestamp with time zone NOT NULL,
    fenced_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT canonical_writer_fence_id_check CHECK ((id = 1))
);
CREATE TABLE @schema@.canonical_writer_park (
    id smallint NOT NULL,
    undecodable_height bigint NOT NULL,
    consensus_branch_id bigint NOT NULL,
    transaction_version bigint,
    tip_unconfirmed boolean NOT NULL,
    lease_term bigint NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    CONSTRAINT canonical_writer_park_consensus_branch_id_check CHECK (((consensus_branch_id >= 0) AND (consensus_branch_id <= '4294967295'::bigint))),
    CONSTRAINT canonical_writer_park_id_check CHECK ((id = 1)),
    CONSTRAINT canonical_writer_park_transaction_version_check CHECK (((transaction_version >= 0) AND (transaction_version <= '4294967295'::bigint))),
    CONSTRAINT canonical_writer_park_undecodable_height_check CHECK (((undecodable_height >= 0) AND (undecodable_height <= '4294967295'::bigint)))
);
CREATE TABLE @schema@.canonical_writer_reorg_halt (
    id smallint NOT NULL,
    required_depth bigint,
    configured_window_blocks bigint,
    covered_depth_blocks bigint,
    lease_term bigint NOT NULL,
    revision bigint NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT canonical_writer_reorg_halt_check CHECK (((required_depth IS NULL) = (configured_window_blocks IS NULL))),
    CONSTRAINT canonical_writer_reorg_halt_check1 CHECK (((required_depth IS NULL) = (covered_depth_blocks IS NULL))),
    CONSTRAINT canonical_writer_reorg_halt_configured_window_blocks_check CHECK (((configured_window_blocks >= 0) AND (configured_window_blocks <= '4294967295'::bigint))),
    CONSTRAINT canonical_writer_reorg_halt_covered_depth_blocks_check CHECK (((covered_depth_blocks >= 0) AND (covered_depth_blocks <= '4294967295'::bigint))),
    CONSTRAINT canonical_writer_reorg_halt_id_check CHECK ((id = 1)),
    CONSTRAINT canonical_writer_reorg_halt_required_depth_check CHECK (((required_depth >= 0) AND (required_depth <= '4294967295'::bigint))),
    CONSTRAINT canonical_writer_reorg_halt_revision_check CHECK ((revision >= 1))
);
CREATE TABLE @schema@.chain_epoch (
    epoch_id bigint NOT NULL,
    visible_tip_height bigint NOT NULL,
    visible_tip_hash bytea NOT NULL,
    settled_tip_height bigint NOT NULL,
    settled_tip_hash bytea NOT NULL,
    event_sequence bigint NOT NULL,
    created_at_ms bigint NOT NULL,
    visible_tip_frontiers bytea NOT NULL,
    sequence_digest_version integer NOT NULL,
    sequence_block_count bigint NOT NULL,
    sequence_digest bytea NOT NULL,
    visible_sequence_digest_version integer NOT NULL,
    visible_sequence_block_count bigint NOT NULL,
    visible_sequence_digest bytea NOT NULL
);
CREATE TABLE @schema@.chain_event (
    event_sequence bigint NOT NULL,
    event_kind smallint NOT NULL,
    epoch_id bigint NOT NULL,
    payload_bytes bytea NOT NULL
);
CREATE TABLE @schema@.displaced_block (
    displacement_event_sequence bigint NOT NULL,
    block_height bigint NOT NULL,
    block_hash bytea NOT NULL,
    summary_payload bytea NOT NULL,
    detail_payload bytea NOT NULL
);
CREATE TABLE @schema@.displaced_root (
    final_root_bytes bytea NOT NULL,
    protocol smallint NOT NULL,
    displacement_event_sequence bigint NOT NULL,
    block_height bigint NOT NULL,
    block_hash bytea NOT NULL
);
CREATE TABLE @schema@.light_client_proof (
    height bigint NOT NULL,
    proof_row bytea NOT NULL
);
CREATE TABLE @schema@.live_tail_block (
    height bigint NOT NULL,
    block_hash bytea NOT NULL,
    previous_block_hash bytea NOT NULL,
    compact_block_bytes bytea NOT NULL,
    compact_block_proto bytea NOT NULL,
    canonical_replay_bytes bytea NOT NULL,
    raw_block_bytes bytea,
    raw_tx_slices_bytes bytea
);
ALTER TABLE ONLY @schema@.live_tail_block ALTER COLUMN raw_block_bytes SET STORAGE EXTERNAL;
CREATE TABLE @schema@.mempool_event (
    event_sequence bigint NOT NULL,
    envelope_bytes bytea NOT NULL
);
CREATE TABLE @schema@.mempool_tx (
    transaction_id bytea NOT NULL,
    added_sequence bigint NOT NULL,
    entry_bytes bytea NOT NULL,
    snapshot_wire_bytes bigint,
    CONSTRAINT mempool_tx_snapshot_wire_bytes_check CHECK ((snapshot_wire_bytes > 0))
);
CREATE TABLE @schema@.mempool_writer_state (
    id smallint NOT NULL,
    writer_term bigint NOT NULL,
    writer_identity text NOT NULL,
    snapshot_epoch bigint NOT NULL,
    certified_tip_height bigint,
    certified_tip_hash bytea,
    certification_lost_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    snapshot_certified_at timestamp with time zone,
    snapshot_certified_term bigint,
    latest_sequence bigint NOT NULL,
    oldest_retained_sequence bigint NOT NULL,
    heartbeat_expires_at timestamp with time zone NOT NULL,
    network text NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT mempool_writer_state_check CHECK (((certified_tip_height IS NULL) = (certified_tip_hash IS NULL))),
    CONSTRAINT mempool_writer_state_id_check CHECK ((id = 1))
);
CREATE TABLE @schema@.schema_migrations_v1 (
    from_schema integer NOT NULL,
    to_schema integer NOT NULL,
    compat_floor integer NOT NULL,
    step_checksum bytea NOT NULL,
    step_compatibility text NOT NULL,
    completed_units bigint,
    total_units bigint,
    started_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    finished_at timestamp with time zone,
    CONSTRAINT schema_migrations_v1_check CHECK ((to_schema > from_schema)),
    CONSTRAINT schema_migrations_v1_check1 CHECK (((completed_units IS NULL) = (total_units IS NULL))),
    CONSTRAINT schema_migrations_v1_step_checksum_check CHECK ((octet_length(step_checksum) = 32)),
    CONSTRAINT schema_migrations_v1_step_compatibility_check CHECK ((step_compatibility = ANY (ARRAY['blocking'::text, 'online'::text])))
);
CREATE TABLE @schema@.settled_raw_block_segment_catalog (
    start_height bigint NOT NULL,
    end_height bigint NOT NULL,
    end_hash bytea NOT NULL,
    segment_blocks integer NOT NULL,
    raw_block_content_sha256 bytea CONSTRAINT settled_raw_block_segment_cat_raw_block_content_sha256_not_null NOT NULL,
    raw_block_file_sha256 bytea CONSTRAINT settled_raw_block_segment_catalo_raw_block_file_sha256_not_null NOT NULL,
    raw_block_index_sha256 bytea CONSTRAINT settled_raw_block_segment_catal_raw_block_index_sha256_not_null NOT NULL,
    raw_block_byte_len bigint NOT NULL
);
CREATE TABLE @schema@.settled_segment_catalog (
    start_height bigint NOT NULL,
    end_height bigint NOT NULL,
    end_hash bytea NOT NULL,
    segment_blocks integer NOT NULL,
    modules_mask integer NOT NULL,
    shielded_content_sha256 bytea NOT NULL,
    shielded_file_sha256 bytea NOT NULL,
    shielded_index_sha256 bytea NOT NULL,
    shielded_byte_len bigint NOT NULL,
    supplement_content_sha256 bytea,
    supplement_file_sha256 bytea,
    supplement_index_sha256 bytea,
    supplement_byte_len bigint,
    end_sequence_digest_version integer NOT NULL,
    end_sequence_block_count bigint NOT NULL,
    end_sequence_digest bytea NOT NULL
);
CREATE TABLE @schema@.store_header_v1 (
    id smallint NOT NULL,
    identity text NOT NULL,
    network text NOT NULL,
    schema_version integer NOT NULL,
    compat_floor integer NOT NULL,
    CONSTRAINT store_header_v1_check CHECK (((compat_floor >= 1) AND (compat_floor <= schema_version))),
    CONSTRAINT store_header_v1_id_check CHECK ((id = 1)),
    CONSTRAINT store_header_v1_schema_version_check CHECK ((schema_version >= 1))
);
CREATE TABLE @schema@.store_metadata (
    id smallint NOT NULL,
    canonical_identity text NOT NULL,
    network text NOT NULL,
    raw_blob_retention text NOT NULL,
    light_client_proofs boolean NOT NULL,
    reorg_window_blocks integer NOT NULL,
    history_first_height bigint NOT NULL,
    history_predecessor_height bigint NOT NULL,
    history_predecessor_hash bytea NOT NULL,
    history_predecessor_timestamp bigint NOT NULL,
    history_predecessor_seed bytea NOT NULL,
    history_predecessor_digest bytea NOT NULL,
    construction_manifest_version integer NOT NULL,
    construction_manifest_sha256 bytea NOT NULL,
    cursor_auth_key bytea NOT NULL,
    activation_schedule_json text,
    segment_blocks integer NOT NULL,
    ready boolean NOT NULL,
    visible_epoch_id bigint NOT NULL,
    visible_tip_height bigint NOT NULL,
    visible_tip_hash bytea NOT NULL,
    visible_tip_time bigint NOT NULL,
    visible_tip_commitment_sizes bytea NOT NULL,
    visible_tip_frontiers bytea NOT NULL,
    visible_event_sequence bigint NOT NULL,
    settled_tip_height bigint NOT NULL,
    settled_tip_hash bytea NOT NULL,
    sequence_digest_version integer NOT NULL,
    sequence_block_count bigint NOT NULL,
    sequence_digest bytea NOT NULL,
    visible_sequence_digest_version integer NOT NULL,
    visible_sequence_block_count bigint NOT NULL,
    visible_sequence_digest bytea NOT NULL,
    oldest_retained_event_sequence bigint NOT NULL,
    epoch_created_at_ms bigint NOT NULL,
    visible_tip_published_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT light_client_proofs_need_complete_history CHECK (((NOT light_client_proofs) OR (history_predecessor_height = 0))),
    CONSTRAINT store_metadata_id_check CHECK ((id = 1))
);
CREATE TABLE @schema@.subtree_root (
    protocol smallint NOT NULL,
    subtree_index integer NOT NULL,
    root_hash bytea NOT NULL,
    completing_height bigint NOT NULL
);
CREATE TABLE @schema@.transaction_location (
    transaction_id bytea NOT NULL,
    block_height bigint NOT NULL,
    block_hash bytea NOT NULL,
    tx_index integer NOT NULL,
    is_coinbase boolean NOT NULL,
    raw_offset bigint NOT NULL,
    raw_len bigint NOT NULL,
    serialized_digest bytea
);
CREATE TABLE @schema@.tree_state_checkpoint (
    height bigint NOT NULL,
    block_hash bytea NOT NULL,
    block_time bigint NOT NULL,
    frontiers_bytes bytea NOT NULL
);
CREATE TABLE @schema@.tree_state_verification (
    id smallint NOT NULL,
    next_height bigint NOT NULL,
    damage_site text,
    damage_height bigint,
    damage_pool text,
    lease_term bigint NOT NULL,
    revision bigint NOT NULL,
    recorded_at timestamp with time zone NOT NULL,
    CONSTRAINT tree_state_verification_check CHECK (((damage_height IS NULL) = ((damage_site IS NULL) OR (damage_site = 'unknown'::text)))),
    CONSTRAINT tree_state_verification_check1 CHECK (((damage_pool IS NULL) OR (damage_site IS NOT NULL))),
    CONSTRAINT tree_state_verification_damage_height_check CHECK (((damage_height >= 0) AND (damage_height <= '4294967295'::bigint))),
    CONSTRAINT tree_state_verification_damage_site_check CHECK ((damage_site = ANY (ARRAY['row'::text, 'at_or_above'::text, 'unknown'::text]))),
    CONSTRAINT tree_state_verification_id_check CHECK ((id = 1)),
    CONSTRAINT tree_state_verification_next_height_check CHECK (((next_height >= 0) AND (next_height <= '4294967295'::bigint))),
    CONSTRAINT tree_state_verification_revision_check CHECK ((revision >= 1))
);
CREATE TABLE @schema@.writer_freshness (
    id smallint NOT NULL,
    state smallint NOT NULL,
    confirmed_height bigint,
    confirmed_hash bytea,
    upstream_committed_height bigint,
    upstream_estimated_height bigint,
    lease_term bigint NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    CONSTRAINT writer_freshness_check CHECK (((confirmed_height IS NULL) = (confirmed_hash IS NULL))),
    CONSTRAINT writer_freshness_confirmed_hash_check CHECK ((octet_length(confirmed_hash) = 32)),
    CONSTRAINT writer_freshness_confirmed_height_check CHECK (((confirmed_height >= 0) AND (confirmed_height <= '4294967295'::bigint))),
    CONSTRAINT writer_freshness_id_check CHECK ((id = 1)),
    CONSTRAINT writer_freshness_upstream_committed_height_check CHECK (((upstream_committed_height >= 0) AND (upstream_committed_height <= '4294967295'::bigint))),
    CONSTRAINT writer_freshness_upstream_estimated_height_check CHECK (((upstream_estimated_height >= 0) AND (upstream_estimated_height <= '4294967295'::bigint)))
);
ALTER TABLE ONLY @schema@.block_header
    ADD CONSTRAINT block_header_block_hash_key UNIQUE (block_hash);
ALTER TABLE ONLY @schema@.block_header
    ADD CONSTRAINT block_header_pkey PRIMARY KEY (height);
ALTER TABLE ONLY @schema@.block_spent_output
    ADD CONSTRAINT block_spent_output_pkey PRIMARY KEY (height);
ALTER TABLE ONLY @schema@.block_spent_output_script
    ADD CONSTRAINT block_spent_output_script_pkey PRIMARY KEY (height, chunk_index);
ALTER TABLE ONLY @schema@.canonical_standard_fee
    ADD CONSTRAINT canonical_standard_fee_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.canonical_writer_fence
    ADD CONSTRAINT canonical_writer_fence_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.canonical_writer_park
    ADD CONSTRAINT canonical_writer_park_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.canonical_writer_reorg_halt
    ADD CONSTRAINT canonical_writer_reorg_halt_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.chain_epoch
    ADD CONSTRAINT chain_epoch_pkey PRIMARY KEY (epoch_id);
ALTER TABLE ONLY @schema@.chain_event
    ADD CONSTRAINT chain_event_pkey PRIMARY KEY (event_sequence);
ALTER TABLE ONLY @schema@.displaced_block
    ADD CONSTRAINT displaced_block_pkey PRIMARY KEY (displacement_event_sequence, block_height, block_hash);
ALTER TABLE ONLY @schema@.displaced_root
    ADD CONSTRAINT displaced_root_pkey PRIMARY KEY (final_root_bytes, protocol, displacement_event_sequence, block_height, block_hash);
ALTER TABLE ONLY @schema@.light_client_proof
    ADD CONSTRAINT light_client_proof_pkey PRIMARY KEY (height);
ALTER TABLE ONLY @schema@.live_tail_block
    ADD CONSTRAINT live_tail_block_pkey PRIMARY KEY (height);
ALTER TABLE ONLY @schema@.mempool_event
    ADD CONSTRAINT mempool_event_pkey PRIMARY KEY (event_sequence);
ALTER TABLE ONLY @schema@.mempool_tx
    ADD CONSTRAINT mempool_tx_pkey PRIMARY KEY (transaction_id);
ALTER TABLE ONLY @schema@.mempool_writer_state
    ADD CONSTRAINT mempool_writer_state_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.schema_migrations_v1
    ADD CONSTRAINT schema_migrations_v1_pkey PRIMARY KEY (to_schema);
ALTER TABLE ONLY @schema@.settled_raw_block_segment_catalog
    ADD CONSTRAINT settled_raw_block_segment_catalog_end_height_key UNIQUE (end_height);
ALTER TABLE ONLY @schema@.settled_raw_block_segment_catalog
    ADD CONSTRAINT settled_raw_block_segment_catalog_pkey PRIMARY KEY (start_height);
ALTER TABLE ONLY @schema@.settled_segment_catalog
    ADD CONSTRAINT settled_segment_catalog_end_height_key UNIQUE (end_height);
ALTER TABLE ONLY @schema@.settled_segment_catalog
    ADD CONSTRAINT settled_segment_catalog_pkey PRIMARY KEY (start_height);
ALTER TABLE ONLY @schema@.store_header_v1
    ADD CONSTRAINT store_header_v1_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.store_metadata
    ADD CONSTRAINT store_metadata_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.subtree_root
    ADD CONSTRAINT subtree_root_pkey PRIMARY KEY (protocol, subtree_index);
ALTER TABLE ONLY @schema@.transaction_location
    ADD CONSTRAINT transaction_location_pkey PRIMARY KEY (transaction_id);
ALTER TABLE ONLY @schema@.tree_state_checkpoint
    ADD CONSTRAINT tree_state_checkpoint_pkey PRIMARY KEY (height);
ALTER TABLE ONLY @schema@.tree_state_verification
    ADD CONSTRAINT tree_state_verification_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.writer_freshness
    ADD CONSTRAINT writer_freshness_pkey PRIMARY KEY (id);
CREATE INDEX idx_displaced_block_hash ON @schema@.displaced_block USING btree (block_hash, displacement_event_sequence DESC);
CREATE INDEX idx_transaction_location_height ON @schema@.transaction_location USING btree (block_height);

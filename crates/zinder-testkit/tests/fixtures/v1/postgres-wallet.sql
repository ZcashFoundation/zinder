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
COMMENT ON SCHEMA @schema@ IS 'Zinder wallet projection schema v1 bound to canonical schema @canonical_schema@';
SET default_tablespace = '';
SET default_table_access_method = heap;
CREATE TABLE @schema@.live_address_balance_delta (
    block_hash bytea NOT NULL,
    lock_hash bytea NOT NULL,
    balance_delta bigint NOT NULL,
    CONSTRAINT live_address_balance_delta_block_hash_check CHECK ((octet_length(block_hash) = 32)),
    CONSTRAINT live_address_balance_delta_lock_hash_check CHECK ((octet_length(lock_hash) = 32))
);
CREATE TABLE @schema@.live_address_transaction (
    block_hash bytea NOT NULL,
    lock_hash bytea NOT NULL,
    block_height bigint NOT NULL,
    tx_index_in_block bigint NOT NULL,
    transaction_id bytea NOT NULL,
    CONSTRAINT live_address_transaction_block_hash_check CHECK ((octet_length(block_hash) = 32)),
    CONSTRAINT live_address_transaction_block_height_check CHECK (((block_height >= 0) AND (block_height <= '4294967295'::bigint))),
    CONSTRAINT live_address_transaction_lock_hash_check CHECK ((octet_length(lock_hash) = 32)),
    CONSTRAINT live_address_transaction_transaction_id_check CHECK ((octet_length(transaction_id) = 32)),
    CONSTRAINT live_address_transaction_tx_index_in_block_check CHECK (((tx_index_in_block >= 0) AND (tx_index_in_block <= '4294967295'::bigint)))
);
CREATE TABLE @schema@.live_block (
    block_hash bytea NOT NULL,
    height bigint NOT NULL,
    parent_hash bytea NOT NULL,
    displaced boolean DEFAULT false NOT NULL,
    displaced_at timestamp with time zone,
    source_sequence_digest_before bytea,
    source_sequence_digest_after bytea,
    same_block_created_outpoints bytea,
    CONSTRAINT live_block_block_hash_check CHECK ((octet_length(block_hash) = 32)),
    CONSTRAINT live_block_check CHECK ((block_hash <> parent_hash)),
    CONSTRAINT live_block_check1 CHECK ((((displaced = false) AND (displaced_at IS NULL)) OR ((displaced = true) AND (displaced_at IS NOT NULL)))),
    CONSTRAINT live_block_check2 CHECK ((((source_sequence_digest_before IS NULL) AND (source_sequence_digest_after IS NULL)) OR ((source_sequence_digest_before IS NOT NULL) AND (source_sequence_digest_after IS NOT NULL)))),
    CONSTRAINT live_block_height_check CHECK (((height >= 0) AND (height <= '4294967295'::bigint))),
    CONSTRAINT live_block_parent_hash_check CHECK ((octet_length(parent_hash) = 32)),
    CONSTRAINT live_block_same_block_created_outpoints_check CHECK (((octet_length(same_block_created_outpoints) % 36) = 0)),
    CONSTRAINT live_block_source_sequence_digest_after_check CHECK ((octet_length(source_sequence_digest_after) = 42)),
    CONSTRAINT live_block_source_sequence_digest_before_check CHECK ((octet_length(source_sequence_digest_before) = 42))
);
CREATE TABLE @schema@.live_created_output (
    block_hash bytea NOT NULL,
    creating_txid bytea NOT NULL,
    output_index bigint NOT NULL,
    lock_hash bytea NOT NULL,
    encoded_lock bytea NOT NULL,
    creating_height bigint NOT NULL,
    creating_tx_index bigint NOT NULL,
    value_zat bigint NOT NULL,
    CONSTRAINT live_created_output_block_hash_check CHECK ((octet_length(block_hash) = 32)),
    CONSTRAINT live_created_output_creating_height_check CHECK (((creating_height >= 0) AND (creating_height <= '4294967295'::bigint))),
    CONSTRAINT live_created_output_creating_tx_index_check CHECK (((creating_tx_index >= 0) AND (creating_tx_index <= '4294967295'::bigint))),
    CONSTRAINT live_created_output_creating_txid_check CHECK ((octet_length(creating_txid) = 32)),
    CONSTRAINT live_created_output_encoded_lock_check CHECK (
CASE
    WHEN (octet_length(encoded_lock) = 0) THEN false
    WHEN (get_byte(encoded_lock, 0) = 0) THEN (octet_length(encoded_lock) >= 2)
    WHEN (get_byte(encoded_lock, 0) = ANY (ARRAY[1, 2])) THEN (octet_length(encoded_lock) = 21)
    WHEN (get_byte(encoded_lock, 0) = 3) THEN (octet_length(encoded_lock) = 35)
    ELSE false
END),
    CONSTRAINT live_created_output_lock_hash_check CHECK ((octet_length(lock_hash) = 32)),
    CONSTRAINT live_created_output_output_index_check CHECK (((output_index >= 0) AND (output_index <= '4294967295'::bigint))),
    CONSTRAINT live_created_output_value_zat_check CHECK ((value_zat >= 0))
);
CREATE TABLE @schema@.live_spent_output (
    block_hash bytea NOT NULL,
    creating_txid bytea NOT NULL,
    output_index bigint NOT NULL,
    spending_txid bytea NOT NULL,
    spending_height bigint NOT NULL,
    spending_tx_index bigint NOT NULL,
    input_index bigint NOT NULL,
    input_kind smallint NOT NULL,
    CONSTRAINT live_spent_output_block_hash_check CHECK ((octet_length(block_hash) = 32)),
    CONSTRAINT live_spent_output_creating_txid_check CHECK ((octet_length(creating_txid) = 32)),
    CONSTRAINT live_spent_output_input_index_check CHECK (((input_index >= 0) AND (input_index <= '4294967295'::bigint))),
    CONSTRAINT live_spent_output_input_kind_check CHECK ((input_kind = ANY (ARRAY[0, 1]))),
    CONSTRAINT live_spent_output_output_index_check CHECK (((output_index >= 0) AND (output_index <= '4294967295'::bigint))),
    CONSTRAINT live_spent_output_spending_height_check CHECK (((spending_height >= 0) AND (spending_height <= '4294967295'::bigint))),
    CONSTRAINT live_spent_output_spending_tx_index_check CHECK (((spending_tx_index >= 0) AND (spending_tx_index <= '4294967295'::bigint))),
    CONSTRAINT live_spent_output_spending_txid_check CHECK ((octet_length(spending_txid) = 32))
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
CREATE TABLE @schema@.settled_address_balance (
    lock_hash bytea NOT NULL,
    balance_zat bigint NOT NULL,
    CONSTRAINT settled_address_balance_balance_zat_check CHECK ((balance_zat > 0)),
    CONSTRAINT settled_address_balance_lock_hash_check CHECK ((octet_length(lock_hash) = 32))
);
CREATE TABLE @schema@.settled_address_tx_chunk (
    lock_hash bytea NOT NULL,
    first_height bigint NOT NULL,
    first_tx_index bigint NOT NULL,
    last_height bigint NOT NULL,
    last_tx_index bigint NOT NULL,
    entry_count smallint NOT NULL,
    entries bytea NOT NULL,
    CONSTRAINT settled_address_tx_chunk_check CHECK ((octet_length(entries) = (40 * entry_count))),
    CONSTRAINT settled_address_tx_chunk_check1 CHECK (((last_height > first_height) OR ((last_height = first_height) AND (last_tx_index >= first_tx_index)))),
    CONSTRAINT settled_address_tx_chunk_check2 CHECK (((entry_count > 1) OR ((last_height = first_height) AND (last_tx_index = first_tx_index)))),
    CONSTRAINT settled_address_tx_chunk_entry_count_check CHECK (((entry_count >= 1) AND (entry_count <= 128))),
    CONSTRAINT settled_address_tx_chunk_first_height_check CHECK (((first_height >= 0) AND (first_height <= '4294967295'::bigint))),
    CONSTRAINT settled_address_tx_chunk_first_tx_index_check CHECK (((first_tx_index >= 0) AND (first_tx_index <= '4294967295'::bigint))),
    CONSTRAINT settled_address_tx_chunk_last_height_check CHECK (((last_height >= 0) AND (last_height <= '4294967295'::bigint))),
    CONSTRAINT settled_address_tx_chunk_last_tx_index_check CHECK (((last_tx_index >= 0) AND (last_tx_index <= '4294967295'::bigint))),
    CONSTRAINT settled_address_tx_chunk_lock_hash_check CHECK ((octet_length(lock_hash) = 32))
);
ALTER TABLE ONLY @schema@.settled_address_tx_chunk ALTER COLUMN entries SET STORAGE EXTERNAL;
CREATE TABLE @schema@.settled_block_hash (
    height bigint NOT NULL,
    block_hash bytea NOT NULL,
    CONSTRAINT settled_block_hash_block_hash_check CHECK ((octet_length(block_hash) = 32)),
    CONSTRAINT settled_block_hash_height_check CHECK (((height >= 0) AND (height <= '4294967295'::bigint)))
);
CREATE TABLE @schema@.settled_spent_output (
    creating_txid bytea NOT NULL,
    output_index bigint NOT NULL,
    spending_txid bytea NOT NULL,
    spending_height bigint NOT NULL,
    spending_tx_index bigint NOT NULL,
    input_index bigint NOT NULL,
    input_kind smallint NOT NULL,
    CONSTRAINT settled_spent_output_creating_txid_check CHECK ((octet_length(creating_txid) = 32)),
    CONSTRAINT settled_spent_output_input_index_check CHECK (((input_index >= 0) AND (input_index <= '4294967295'::bigint))),
    CONSTRAINT settled_spent_output_input_kind_check CHECK ((input_kind = ANY (ARRAY[0, 1]))),
    CONSTRAINT settled_spent_output_output_index_check CHECK (((output_index >= 0) AND (output_index <= '4294967295'::bigint))),
    CONSTRAINT settled_spent_output_spending_height_check CHECK (((spending_height >= 0) AND (spending_height <= '4294967295'::bigint))),
    CONSTRAINT settled_spent_output_spending_tx_index_check CHECK (((spending_tx_index >= 0) AND (spending_tx_index <= '4294967295'::bigint))),
    CONSTRAINT settled_spent_output_spending_txid_check CHECK ((octet_length(spending_txid) = 32))
);
CREATE TABLE @schema@.settled_unspent_output (
    creating_txid bytea NOT NULL,
    output_index bigint NOT NULL,
    lock_hash bytea NOT NULL,
    encoded_lock bytea NOT NULL,
    creating_height bigint NOT NULL,
    creating_tx_index bigint NOT NULL,
    value_zat bigint NOT NULL,
    CONSTRAINT settled_unspent_output_creating_height_check CHECK (((creating_height >= 0) AND (creating_height <= '4294967295'::bigint))),
    CONSTRAINT settled_unspent_output_creating_tx_index_check CHECK (((creating_tx_index >= 0) AND (creating_tx_index <= '4294967295'::bigint))),
    CONSTRAINT settled_unspent_output_creating_txid_check CHECK ((octet_length(creating_txid) = 32)),
    CONSTRAINT settled_unspent_output_encoded_lock_check CHECK (
CASE
    WHEN (octet_length(encoded_lock) = 0) THEN false
    WHEN (get_byte(encoded_lock, 0) = 0) THEN (octet_length(encoded_lock) >= 2)
    WHEN (get_byte(encoded_lock, 0) = ANY (ARRAY[1, 2])) THEN (octet_length(encoded_lock) = 21)
    WHEN (get_byte(encoded_lock, 0) = 3) THEN (octet_length(encoded_lock) = 35)
    ELSE false
END),
    CONSTRAINT settled_unspent_output_lock_hash_check CHECK ((octet_length(lock_hash) = 32)),
    CONSTRAINT settled_unspent_output_output_index_check CHECK (((output_index >= 0) AND (output_index <= '4294967295'::bigint))),
    CONSTRAINT settled_unspent_output_value_zat_check CHECK ((value_zat >= 0))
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
CREATE TABLE @schema@.wallet_control (
    id smallint NOT NULL,
    store_identity text NOT NULL,
    schema_version integer NOT NULL,
    value_encoding_version integer NOT NULL,
    network_id integer NOT NULL,
    canonical_contract_identity text NOT NULL,
    required_canonical_replay_format_version bigint CONSTRAINT wallet_control_required_canonical_replay_format_versio_not_null NOT NULL,
    required_canonical_facts_digest_version integer NOT NULL,
    required_canonical_sequence_digest_version integer CONSTRAINT wallet_control_required_canonical_sequence_digest_vers_not_null NOT NULL,
    supported_reorg_depth bigint NOT NULL,
    writer_generation bigint NOT NULL,
    build_state smallint NOT NULL,
    settled_tip_height bigint NOT NULL,
    settled_tip_hash bytea NOT NULL,
    source_chain_epoch_id bigint,
    source_tip_height bigint,
    source_tip_hash bytea,
    source_event_sequence bigint,
    source_event_cursor bytea,
    source_sequence_digest_version integer,
    source_sequence_block_count bigint,
    source_sequence_digest bytea,
    accumulator_version integer,
    projection_accumulator bytea,
    transparent_unspent_output_count bigint,
    transparent_unspent_output_by_address_count bigint,
    transparent_spent_output_count bigint,
    transparent_address_transaction_count bigint,
    transparent_address_balance_count bigint,
    reorg_undo_count bigint,
    block_hash_by_height_count bigint,
    utxo_count bigint,
    total_value_zat bigint,
    utxo_commitment_scheme_id integer,
    utxo_commitment bytea,
    updated_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT wallet_control_accumulator_version_check CHECK ((accumulator_version = 1)),
    CONSTRAINT wallet_control_block_hash_by_height_count_check CHECK ((block_hash_by_height_count >= 0)),
    CONSTRAINT wallet_control_build_state_check CHECK ((build_state = ANY (ARRAY[1, 2]))),
    CONSTRAINT wallet_control_canonical_contract_identity_check CHECK (((canonical_contract_identity = 'canonical'::text) AND ((octet_length(canonical_contract_identity) >= 1) AND (octet_length(canonical_contract_identity) <= 65535)))),
    CONSTRAINT wallet_control_check CHECK ((((build_state = 1) AND (source_chain_epoch_id IS NULL) AND (source_tip_height IS NULL) AND (source_tip_hash IS NULL) AND (source_event_sequence IS NULL) AND (source_event_cursor IS NULL) AND (source_sequence_digest_version IS NULL) AND (source_sequence_block_count IS NULL) AND (source_sequence_digest IS NULL) AND (accumulator_version IS NULL) AND (projection_accumulator IS NULL) AND (transparent_unspent_output_count IS NULL) AND (transparent_unspent_output_by_address_count IS NULL) AND (transparent_spent_output_count IS NULL) AND (transparent_address_transaction_count IS NULL) AND (transparent_address_balance_count IS NULL) AND (reorg_undo_count IS NULL) AND (block_hash_by_height_count IS NULL) AND (utxo_count IS NULL) AND (total_value_zat IS NULL) AND (utxo_commitment_scheme_id IS NULL) AND (utxo_commitment IS NULL)) OR ((build_state = 2) AND (source_chain_epoch_id IS NOT NULL) AND (source_tip_height IS NOT NULL) AND (source_tip_hash IS NOT NULL) AND (source_event_sequence IS NOT NULL) AND (source_event_cursor IS NOT NULL) AND (source_sequence_digest_version IS NOT NULL) AND (source_sequence_block_count IS NOT NULL) AND (source_sequence_digest IS NOT NULL) AND (accumulator_version IS NOT NULL) AND (projection_accumulator IS NOT NULL) AND (transparent_unspent_output_count IS NOT NULL) AND (transparent_unspent_output_by_address_count IS NOT NULL) AND (transparent_spent_output_count IS NOT NULL) AND (transparent_address_transaction_count IS NOT NULL) AND (transparent_address_balance_count IS NOT NULL) AND (reorg_undo_count IS NOT NULL) AND (block_hash_by_height_count IS NOT NULL) AND (utxo_count IS NOT NULL) AND (total_value_zat IS NOT NULL) AND (utxo_commitment_scheme_id IS NOT NULL) AND (utxo_commitment IS NOT NULL) AND (settled_tip_height <= source_tip_height) AND ((settled_tip_height < source_tip_height) OR (settled_tip_hash = source_tip_hash)) AND ((source_tip_height - settled_tip_height) <= supported_reorg_depth) AND (reorg_undo_count = (source_tip_height - settled_tip_height)) AND (block_hash_by_height_count = source_sequence_block_count) AND (transparent_unspent_output_count = transparent_unspent_output_by_address_count) AND (transparent_unspent_output_count = utxo_count)))),
    CONSTRAINT wallet_control_check1 CHECK (
CASE
    WHEN ((build_state = 2) AND (octet_length(source_event_cursor) = 9)) THEN ((get_byte(source_event_cursor, 0) = 1) AND ((((((((((get_byte(source_event_cursor, 1))::bigint << 56) | ((get_byte(source_event_cursor, 2))::bigint << 48)) | ((get_byte(source_event_cursor, 3))::bigint << 40)) | ((get_byte(source_event_cursor, 4))::bigint << 32)) | ((get_byte(source_event_cursor, 5))::bigint << 24)) | ((get_byte(source_event_cursor, 6))::bigint << 16)) | ((get_byte(source_event_cursor, 7))::bigint << 8)) | (get_byte(source_event_cursor, 8))::bigint) = source_event_sequence))
    WHEN (build_state = 1) THEN (source_event_cursor IS NULL)
    ELSE false
END),
    CONSTRAINT wallet_control_id_check CHECK ((id = 1)),
    CONSTRAINT wallet_control_network_id_check CHECK ((network_id = ANY (ARRAY[1, 2, 3]))),
    CONSTRAINT wallet_control_projection_accumulator_check CHECK ((octet_length(projection_accumulator) = 2048)),
    CONSTRAINT wallet_control_reorg_undo_count_check CHECK ((reorg_undo_count >= 0)),
    CONSTRAINT wallet_control_required_canonical_facts_digest_version_check CHECK ((required_canonical_facts_digest_version = 1)),
    CONSTRAINT wallet_control_required_canonical_replay_format_version_check CHECK ((required_canonical_replay_format_version = 1)),
    CONSTRAINT wallet_control_required_canonical_sequence_digest_version_check CHECK ((required_canonical_sequence_digest_version = 1)),
    CONSTRAINT wallet_control_schema_version_check CHECK ((schema_version >= 1)),
    CONSTRAINT wallet_control_settled_tip_hash_check CHECK ((octet_length(settled_tip_hash) = 32)),
    CONSTRAINT wallet_control_settled_tip_height_check CHECK (((settled_tip_height >= 0) AND (settled_tip_height <= '4294967295'::bigint))),
    CONSTRAINT wallet_control_source_chain_epoch_id_check CHECK ((source_chain_epoch_id >= 0)),
    CONSTRAINT wallet_control_source_event_cursor_check CHECK ((octet_length(source_event_cursor) = 9)),
    CONSTRAINT wallet_control_source_event_sequence_check CHECK ((source_event_sequence >= 1)),
    CONSTRAINT wallet_control_source_sequence_block_count_check CHECK ((source_sequence_block_count >= 1)),
    CONSTRAINT wallet_control_source_sequence_digest_check CHECK ((octet_length(source_sequence_digest) = 32)),
    CONSTRAINT wallet_control_source_sequence_digest_version_check CHECK ((source_sequence_digest_version = 1)),
    CONSTRAINT wallet_control_source_tip_hash_check CHECK ((octet_length(source_tip_hash) = 32)),
    CONSTRAINT wallet_control_source_tip_height_check CHECK (((source_tip_height >= 0) AND (source_tip_height <= '4294967295'::bigint))),
    CONSTRAINT wallet_control_store_identity_check CHECK ((store_identity = 'wallet'::text)),
    CONSTRAINT wallet_control_supported_reorg_depth_check CHECK (((supported_reorg_depth >= 0) AND (supported_reorg_depth <= '4294967295'::bigint))),
    CONSTRAINT wallet_control_total_value_zat_check CHECK ((total_value_zat >= 0)),
    CONSTRAINT wallet_control_transparent_address_balance_count_check CHECK ((transparent_address_balance_count >= 0)),
    CONSTRAINT wallet_control_transparent_address_transaction_count_check CHECK ((transparent_address_transaction_count >= 0)),
    CONSTRAINT wallet_control_transparent_spent_output_count_check CHECK ((transparent_spent_output_count >= 0)),
    CONSTRAINT wallet_control_transparent_unspent_output_by_address_coun_check CHECK ((transparent_unspent_output_by_address_count >= 0)),
    CONSTRAINT wallet_control_transparent_unspent_output_count_check CHECK ((transparent_unspent_output_count >= 0)),
    CONSTRAINT wallet_control_utxo_commitment_check CHECK ((octet_length(utxo_commitment) = 2048)),
    CONSTRAINT wallet_control_utxo_commitment_scheme_id_check CHECK ((utxo_commitment_scheme_id = 1)),
    CONSTRAINT wallet_control_utxo_count_check CHECK ((utxo_count >= 0)),
    CONSTRAINT wallet_control_value_encoding_version_check CHECK ((value_encoding_version = 1)),
    CONSTRAINT wallet_control_writer_generation_check CHECK ((writer_generation >= 0))
);
CREATE TABLE @schema@.wallet_writer_fence (
    id smallint NOT NULL,
    owner_id text NOT NULL,
    instance_id uuid DEFAULT gen_random_uuid() NOT NULL,
    lease_term bigint NOT NULL,
    lease_expires_at timestamp with time zone NOT NULL,
    fenced_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT wallet_writer_fence_id_check CHECK ((id = 1)),
    CONSTRAINT wallet_writer_fence_lease_term_check CHECK ((lease_term >= 1)),
    CONSTRAINT wallet_writer_fence_owner_id_check CHECK ((octet_length(owner_id) > 0))
);
ALTER TABLE ONLY @schema@.live_address_balance_delta
    ADD CONSTRAINT live_address_balance_delta_pkey PRIMARY KEY (block_hash, lock_hash);
ALTER TABLE ONLY @schema@.live_address_transaction
    ADD CONSTRAINT live_address_transaction_pkey PRIMARY KEY (block_hash, lock_hash, block_height, tx_index_in_block);
ALTER TABLE ONLY @schema@.live_block
    ADD CONSTRAINT live_block_pkey PRIMARY KEY (block_hash);
ALTER TABLE ONLY @schema@.live_created_output
    ADD CONSTRAINT live_created_output_pkey PRIMARY KEY (block_hash, creating_txid, output_index);
ALTER TABLE ONLY @schema@.live_spent_output
    ADD CONSTRAINT live_spent_output_pkey PRIMARY KEY (block_hash, creating_txid, output_index);
ALTER TABLE ONLY @schema@.schema_migrations_v1
    ADD CONSTRAINT schema_migrations_v1_pkey PRIMARY KEY (to_schema);
ALTER TABLE ONLY @schema@.settled_address_balance
    ADD CONSTRAINT settled_address_balance_pkey PRIMARY KEY (lock_hash);
ALTER TABLE ONLY @schema@.settled_address_tx_chunk
    ADD CONSTRAINT settled_address_tx_chunk_pkey PRIMARY KEY (lock_hash, first_height, first_tx_index);
ALTER TABLE ONLY @schema@.settled_block_hash
    ADD CONSTRAINT settled_block_hash_block_hash_key UNIQUE (block_hash);
ALTER TABLE ONLY @schema@.settled_block_hash
    ADD CONSTRAINT settled_block_hash_pkey PRIMARY KEY (height);
ALTER TABLE ONLY @schema@.settled_spent_output
    ADD CONSTRAINT settled_spent_output_pkey PRIMARY KEY (creating_txid, output_index);
ALTER TABLE ONLY @schema@.settled_unspent_output
    ADD CONSTRAINT settled_unspent_output_pkey PRIMARY KEY (creating_txid, output_index);
ALTER TABLE ONLY @schema@.store_header_v1
    ADD CONSTRAINT store_header_v1_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.wallet_control
    ADD CONSTRAINT wallet_control_pkey PRIMARY KEY (id);
ALTER TABLE ONLY @schema@.wallet_writer_fence
    ADD CONSTRAINT wallet_writer_fence_pkey PRIMARY KEY (id);
CREATE INDEX idx_live_address_balance_delta_address ON @schema@.live_address_balance_delta USING btree (lock_hash) INCLUDE (block_hash, balance_delta);
CREATE INDEX idx_live_address_transaction_address ON @schema@.live_address_transaction USING btree (lock_hash, block_height, tx_index_in_block) INCLUDE (block_hash, transaction_id);
CREATE UNIQUE INDEX idx_live_block_active_height ON @schema@.live_block USING btree (height) WHERE (displaced = false);
CREATE INDEX idx_live_block_displaced_at ON @schema@.live_block USING btree (displaced_at) WHERE (displaced = true);
CREATE INDEX idx_live_created_output_address ON @schema@.live_created_output USING btree (block_hash, lock_hash, creating_height, creating_txid, output_index);
CREATE INDEX idx_live_created_output_outpoint ON @schema@.live_created_output USING btree (creating_txid, output_index) INCLUDE (block_hash);
CREATE INDEX idx_live_spent_output_outpoint ON @schema@.live_spent_output USING btree (creating_txid, output_index) INCLUDE (block_hash);
CREATE INDEX idx_settled_unspent_output_address ON @schema@.settled_unspent_output USING btree (lock_hash, creating_height, creating_txid, output_index);
ALTER TABLE ONLY @schema@.live_address_balance_delta
    ADD CONSTRAINT live_address_balance_delta_block_hash_fkey FOREIGN KEY (block_hash) REFERENCES @schema@.live_block(block_hash) ON DELETE CASCADE;
ALTER TABLE ONLY @schema@.live_address_transaction
    ADD CONSTRAINT live_address_transaction_block_hash_fkey FOREIGN KEY (block_hash) REFERENCES @schema@.live_block(block_hash) ON DELETE CASCADE;
ALTER TABLE ONLY @schema@.live_created_output
    ADD CONSTRAINT live_created_output_block_hash_fkey FOREIGN KEY (block_hash) REFERENCES @schema@.live_block(block_hash) ON DELETE CASCADE;
ALTER TABLE ONLY @schema@.live_spent_output
    ADD CONSTRAINT live_spent_output_block_hash_fkey FOREIGN KEY (block_hash) REFERENCES @schema@.live_block(block_hash) ON DELETE CASCADE;

//! Independently captured Mainnet NU8 single-block decoder fixtures.
//!
//! Each fixture pairs raw Mainnet block bytes with node-decoded block and
//! transaction records captured from Blockchair's raw block and raw
//! transaction APIs and cross-checked against an independent public explorer
//! (`zcashexplorer.app` or `ZecBlock`). Expected compact scan fields are read
//! from those independent verbose records, never from Zinder's decoder.

use eyre::{Result, eyre};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use zinder_core::{
    AuthDigest, BlockHash, BlockHeight, CompactShieldedAction, CompactTransparentInput,
    CompactTransparentOutput, ConsensusBranchId, LockboxDeposit, Network, NetworkUpgradeActivation,
    NetworkUpgradeActivations, PostQuantumOutput, TransactionId, TransparentOutPoint,
    wire::{decode_rpc_auth_digest_hex, decode_rpc_block_hash_hex, decode_rpc_transaction_id_hex},
};

use crate::{
    ZEBRA_MAINNET_BLOCKCHAIN_INFO,
    block_fixtures::{
        ZCASH_MAINNET_NU8_ACTIVATION_BLOCK_3685000, ZCASH_MAINNET_NU8_COINBASE_ONLY_BLOCK_3685003,
        ZCASH_MAINNET_NU8_TRANSPARENT_SPEND_BLOCK_3685001,
    },
    nu8_regtest_chain::Nu8PostQuantumOutput,
};

/// How a Mainnet NU8 fixture's `chainhistoryroot` is backed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Nu8MainnetHistoryRootStatus {
    /// Supplied by recorded node metadata (closing the preceding NU7 tree) and
    /// recorded as a trusted input until independently verified.
    TrustedInput,
    /// Supplied by recorded node metadata and independently reconstructed from
    /// the NU8 history tree leaves starting at activation.
    VerifiedFromNu8Leaves,
}

/// One Mainnet NU8 history leaf input used to reconstruct a post-activation
/// `chainhistoryroot` under ZIP 221 v3.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Nu8MainnetHistoryLeaf {
    /// Block height of this leaf.
    pub height: BlockHeight,
    /// Block hash of this leaf.
    pub block_hash: BlockHash,
    /// Block header timestamp in Unix seconds.
    pub time: u32,
    /// Compact difficulty target (`nBits`).
    pub bits: u32,
    /// Final Sapling note commitment root in RPC display byte order.
    pub final_sapling_root_rpc: [u8; 32],
    /// Final Orchard note commitment root in consensus byte order.
    pub final_orchard_root: [u8; 32],
    /// Final Ironwood note commitment root in consensus byte order.
    pub final_ironwood_root: [u8; 32],
    /// Number of transactions with a nonempty Sapling bundle.
    pub sapling_tx_count: u64,
    /// Number of transactions with a nonempty Orchard bundle.
    pub orchard_tx_count: u64,
    /// Number of transactions with a nonempty Ironwood bundle.
    pub ironwood_tx_count: u64,
}

/// Independent expected facts and compact scan fields for one Mainnet NU8
/// transaction, read from the captured verbose transaction record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Nu8MainnetTransactionOracle {
    /// Transaction identifier.
    pub transaction_id: TransactionId,
    /// ZIP 244 authorization digest.
    pub auth_digest: AuthDigest,
    /// Effective transaction version.
    pub version: u32,
    /// Serialized transaction byte length.
    pub size: usize,
    /// Whether this transaction is the block's coinbase.
    pub is_coinbase: bool,
    /// Block height committed by a coinbase transaction.
    pub coinbase_height: Option<BlockHeight>,
    /// Explicit fee stated by a non-coinbase version-7 transaction, in zatoshis.
    pub explicit_fee_zat: Option<u64>,
    /// Lockbox deposits recorded on a version-7 coinbase transaction.
    pub lockbox_deposits: Vec<LockboxDeposit>,
    /// Legacy transparent inputs in consensus order (coinbase omitted).
    pub script_inputs: Vec<TransparentOutPoint>,
    /// Legacy transparent outputs in consensus order: `(index, value_zat, script_pub_key)`.
    pub script_outputs: Vec<(u32, u64, Vec<u8>)>,
    /// Post-quantum transparent inputs in consensus order.
    pub post_quantum_inputs: Vec<TransparentOutPoint>,
    /// Post-quantum transparent outputs in consensus order.
    pub post_quantum_outputs: Vec<Nu8PostQuantumOutput>,
    /// Compact Ironwood actions in consensus order.
    pub ironwood_actions: Vec<CompactShieldedAction>,
}

impl Nu8MainnetTransactionOracle {
    /// Expected compact legacy transparent inputs derived from the independent
    /// verbose record.
    #[must_use]
    pub fn compact_transparent_inputs(&self) -> Vec<CompactTransparentInput> {
        self.script_inputs
            .iter()
            .map(|outpoint| CompactTransparentInput {
                previous_transaction_id: outpoint.transaction_id,
                previous_output_index: outpoint.output_index,
            })
            .collect()
    }

    /// Expected compact legacy transparent outputs derived from the independent
    /// verbose record.
    #[must_use]
    pub fn compact_transparent_outputs(&self) -> Vec<CompactTransparentOutput> {
        self.script_outputs
            .iter()
            .map(|(_, value_zat, script)| CompactTransparentOutput {
                value_zat: *value_zat,
                script_pub_key: script.clone(),
            })
            .collect()
    }

    /// Expected compact post-quantum inputs derived from the independent
    /// verbose record.
    #[must_use]
    pub fn compact_post_quantum_inputs(&self) -> Vec<CompactTransparentInput> {
        self.post_quantum_inputs
            .iter()
            .map(|outpoint| CompactTransparentInput {
                previous_transaction_id: outpoint.transaction_id,
                previous_output_index: outpoint.output_index,
            })
            .collect()
    }

    /// Expected compact post-quantum outputs derived from the independent
    /// verbose record.
    #[must_use]
    pub fn compact_post_quantum_outputs(&self) -> Vec<PostQuantumOutput> {
        self.post_quantum_outputs
            .iter()
            .map(|output| PostQuantumOutput {
                value_zat: output.value_zat,
                format: output.format,
                scheme: output.scheme,
                commitment: output.commitment,
            })
            .collect()
    }
}

/// One independently captured Mainnet NU8 single-block fixture.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Nu8MainnetBlockFixture {
    /// Block height on Mainnet.
    pub height: BlockHeight,
    /// Block header hash.
    pub block_hash: BlockHash,
    /// Parent block hash.
    pub previous_block_hash: BlockHash,
    /// Block header version.
    pub version: u32,
    /// Block header timestamp in Unix seconds.
    pub time: i64,
    /// Compact difficulty target (`nBits`).
    pub bits: u32,
    /// Transaction Merkle root in internal (consensus) byte order.
    pub merkle_root: [u8; 32],
    /// Header `hashBlockCommitments` in internal (consensus) byte order.
    pub block_commitments: [u8; 32],
    /// `hashChainHistoryRoot` in internal (consensus) byte order.
    pub chain_history_root: [u8; 32],
    /// `hashAuthDataRoot` in internal (consensus) byte order.
    pub auth_data_root: [u8; 32],
    /// Verification status of [`Self::chain_history_root`].
    pub history_root_status: Nu8MainnetHistoryRootStatus,
    /// SHA-256 digest of [`Self::raw_block_bytes`].
    pub raw_sha256: [u8; 32],
    /// Raw consensus-serialized block bytes.
    pub raw_block_bytes: Vec<u8>,
    /// Ordered transaction expectations from the independent verbose records.
    pub transactions: Vec<Nu8MainnetTransactionOracle>,
    /// NU8 history tree leaf inputs when [`Self::history_root_status`] is
    /// [`Nu8MainnetHistoryRootStatus::VerifiedFromNu8Leaves`].
    pub nu8_history_leaves: Vec<Nu8MainnetHistoryLeaf>,
}

impl Nu8MainnetBlockFixture {
    /// Loads the Mainnet NU8 activation block fixture (height 3,685,000).
    ///
    /// # Errors
    ///
    /// Returns an error if the JSON fixture is malformed or its `raw_sha256`
    /// does not match the decoded `raw_block_hex`.
    pub fn load_activation_3685000() -> Result<Self> {
        Self::parse(ZCASH_MAINNET_NU8_ACTIVATION_BLOCK_3685000)
    }

    /// Loads the Mainnet NU8 transparent-spend block fixture (height 3,685,001).
    ///
    /// # Errors
    ///
    /// Returns an error if the JSON fixture is malformed or its `raw_sha256`
    /// does not match the decoded `raw_block_hex`.
    pub fn load_transparent_spend_3685001() -> Result<Self> {
        Self::parse(ZCASH_MAINNET_NU8_TRANSPARENT_SPEND_BLOCK_3685001)
    }

    /// Loads the Mainnet NU8 coinbase-only block fixture (height 3,685,003).
    ///
    /// # Errors
    ///
    /// Returns an error if the JSON fixture is malformed or its `raw_sha256`
    /// does not match the decoded `raw_block_hex`.
    pub fn load_coinbase_only_3685003() -> Result<Self> {
        Self::parse(ZCASH_MAINNET_NU8_COINBASE_ONLY_BLOCK_3685003)
    }

    fn parse(fixture_json: &str) -> Result<Self> {
        let root: Value = serde_json::from_str(fixture_json)?;
        let raw_block_bytes = hex::decode(text_field(&root, "raw_block_hex")?)?;
        let expected_sha256 = fixed_bytes::<32>(text_field(&root, "raw_sha256")?)?;
        let actual_sha256: [u8; 32] = Sha256::digest(&raw_block_bytes).into();
        if actual_sha256 != expected_sha256 {
            return Err(eyre!("fixture raw_sha256 does not match raw_block_hex"));
        }
        let provenance = object_field(&root, "provenance")?;
        let history_root_status = match text_field(provenance, "history_root_status")? {
            "trusted_input" => Nu8MainnetHistoryRootStatus::TrustedInput,
            "verified_from_nu8_leaves" => Nu8MainnetHistoryRootStatus::VerifiedFromNu8Leaves,
            other => return Err(eyre!("unknown history_root_status: {other}")),
        };
        let transactions = array_field(&root, "transactions")?
            .iter()
            .map(parse_transaction_oracle)
            .collect::<Result<Vec<_>>>()?;
        let nu8_history_leaves = root
            .get("nu8_history_leaves")
            .and_then(Value::as_array)
            .map(|entries| {
                entries
                    .iter()
                    .map(parse_history_leaf)
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?
            .unwrap_or_default();

        Ok(Self {
            height: BlockHeight::new(u32::try_from(unsigned_field(&root, "height")?)?),
            block_hash: decode_rpc_block_hash_hex(text_field(&root, "hash")?)?,
            previous_block_hash: decode_rpc_block_hash_hex(text_field(
                &root,
                "previousblockhash",
            )?)?,
            version: u32::try_from(unsigned_field(&root, "version")?)?,
            time: i64::try_from(unsigned_field(&root, "time")?)?,
            bits: u32::from_str_radix(text_field(&root, "bits")?, 16)?,
            merkle_root: rpc_digest_to_internal(text_field(&root, "merkleroot")?)?,
            block_commitments: rpc_digest_to_internal(text_field(&root, "blockcommitments")?)?,
            chain_history_root: rpc_digest_to_internal(text_field(&root, "chainhistoryroot")?)?,
            auth_data_root: rpc_digest_to_internal(text_field(&root, "authdataroot")?)?,
            history_root_status,
            raw_sha256: expected_sha256,
            raw_block_bytes,
            transactions,
            nu8_history_leaves,
        })
    }
}

/// Parses Zebra 8.0.1's Mainnet upgrade schedule from
/// [`ZEBRA_MAINNET_BLOCKCHAIN_INFO`].
///
/// # Errors
///
/// Returns an error if the pinned `getblockchaininfo` JSON is malformed or its
/// upgrade table cannot be constructed.
pub fn mainnet_upgrade_activations() -> Result<NetworkUpgradeActivations> {
    let payload: Value = serde_json::from_str(ZEBRA_MAINNET_BLOCKCHAIN_INFO)?;
    let upgrades = payload
        .get("result")
        .and_then(|rpc_body| rpc_body.get("upgrades"))
        .and_then(Value::as_object)
        .ok_or_else(|| eyre!("ZEBRA_MAINNET_BLOCKCHAIN_INFO lacks result.upgrades"))?;
    let mut activations = Vec::with_capacity(upgrades.len());
    for (branch_hex, entry) in upgrades {
        let branch_id = ConsensusBranchId::new(u32::from_str_radix(branch_hex, 16)?);
        let activation_height =
            BlockHeight::new(u32::try_from(unsigned_field(entry, "activationheight")?)?);
        let name = text_field(entry, "name")?.to_owned();
        activations.push(NetworkUpgradeActivation {
            branch_id,
            activation_height,
            name,
        });
    }
    Ok(NetworkUpgradeActivations::new(
        Network::ZcashMainnet,
        activations,
    )?)
}

fn parse_transaction_oracle(entry: &Value) -> Result<Nu8MainnetTransactionOracle> {
    let coinbase_height = entry
        .get("coinbase_height")
        .and_then(Value::as_u64)
        .map(|height| Ok::<_, eyre::Report>(BlockHeight::new(u32::try_from(height)?)))
        .transpose()?;
    let explicit_fee_zat = entry.get("explicit_fee_zat").and_then(Value::as_u64);
    let lockbox_deposits = array_field(entry, "lockbox_deposits")?
        .iter()
        .map(|deposit| {
            Ok(LockboxDeposit::new(
                u32::try_from(unsigned_field(deposit, "lockbox_id")?)?,
                unsigned_field(deposit, "value_zat")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let script_inputs = parse_outpoints(array_field(entry, "script_inputs")?)?;
    let script_outputs = array_field(entry, "script_outputs")?
        .iter()
        .map(|output| {
            Ok((
                u32::try_from(unsigned_field(output, "n")?)?,
                unsigned_field(output, "value_zat")?,
                hex::decode(text_field(output, "script_pub_key_hex")?)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let post_quantum_inputs = parse_outpoints(array_field(entry, "post_quantum_inputs")?)?;
    let post_quantum_outputs = array_field(entry, "post_quantum_outputs")?
        .iter()
        .map(parse_post_quantum_output)
        .collect::<Result<Vec<_>>>()?;
    let ironwood_actions = array_field(entry, "ironwood_actions")?
        .iter()
        .map(parse_ironwood_action)
        .collect::<Result<Vec<_>>>()?;

    Ok(Nu8MainnetTransactionOracle {
        transaction_id: decode_rpc_transaction_id_hex(text_field(entry, "txid")?)?,
        auth_digest: decode_rpc_auth_digest_hex(text_field(entry, "authdigest")?)?,
        version: u32::try_from(unsigned_field(entry, "version")?)?,
        size: usize::try_from(unsigned_field(entry, "size")?)?,
        is_coinbase: bool_field(entry, "is_coinbase")?,
        coinbase_height,
        explicit_fee_zat,
        lockbox_deposits,
        script_inputs,
        script_outputs,
        post_quantum_inputs,
        post_quantum_outputs,
        ironwood_actions,
    })
}

fn parse_outpoints(entries: &[Value]) -> Result<Vec<TransparentOutPoint>> {
    entries
        .iter()
        .map(|entry| {
            Ok(TransparentOutPoint::new(
                decode_rpc_transaction_id_hex(text_field(entry, "txid")?)?,
                u32::try_from(unsigned_field(entry, "vout")?)?,
            ))
        })
        .collect()
}

fn parse_post_quantum_output(entry: &Value) -> Result<Nu8PostQuantumOutput> {
    Ok(Nu8PostQuantumOutput {
        output_index: u32::try_from(unsigned_field(entry, "n")?)?,
        value_zat: unsigned_field(entry, "value_zat")?,
        format: u8::try_from(unsigned_field(entry, "format")?)?,
        scheme: u8::try_from(unsigned_field(entry, "scheme")?)?,
        commitment: fixed_bytes::<32>(text_field(entry, "commitment")?)?,
    })
}

fn parse_ironwood_action(entry: &Value) -> Result<CompactShieldedAction> {
    Ok(CompactShieldedAction {
        nullifier: fixed_bytes::<32>(text_field(entry, "nullifier")?)?,
        commitment: fixed_bytes::<32>(text_field(entry, "cmx")?)?,
        ephemeral_key: fixed_bytes::<32>(text_field(entry, "ephemeral_key")?)?,
        ciphertext: fixed_bytes::<52>(text_field(entry, "ciphertext_prefix_52")?)?,
    })
}

fn parse_history_leaf(entry: &Value) -> Result<Nu8MainnetHistoryLeaf> {
    Ok(Nu8MainnetHistoryLeaf {
        height: BlockHeight::new(u32::try_from(unsigned_field(entry, "height")?)?),
        block_hash: decode_rpc_block_hash_hex(text_field(entry, "hash")?)?,
        time: u32::try_from(unsigned_field(entry, "time")?)?,
        bits: u32::from_str_radix(text_field(entry, "bits")?, 16)?,
        final_sapling_root_rpc: fixed_bytes::<32>(text_field(entry, "finalsaplingroot")?)?,
        final_orchard_root: fixed_bytes::<32>(text_field(entry, "finalorchardroot")?)?,
        final_ironwood_root: fixed_bytes::<32>(text_field(entry, "finalironwoodroot")?)?,
        sapling_tx_count: unsigned_field(entry, "sapling_tx_count")?,
        orchard_tx_count: unsigned_field(entry, "orchard_tx_count")?,
        ironwood_tx_count: unsigned_field(entry, "ironwood_tx_count")?,
    })
}

fn rpc_digest_to_internal(hex_str: &str) -> Result<[u8; 32]> {
    let mut bytes = fixed_bytes::<32>(hex_str)?;
    bytes.reverse();
    Ok(bytes)
}

fn fixed_bytes<const N: usize>(hex_str: &str) -> Result<[u8; N]> {
    let decoded = hex::decode(hex_str)?;
    decoded
        .try_into()
        .map_err(|bad: Vec<u8>| eyre!("expected {N} bytes, got {}", bad.len()))
}

fn object_field<'a>(object: &'a Value, key: &str) -> Result<&'a Value> {
    object
        .get(key)
        .filter(|candidate| candidate.is_object())
        .ok_or_else(|| eyre!("fixture object field `{key}` is missing"))
}

fn array_field<'a>(object: &'a Value, key: &str) -> Result<&'a [Value]> {
    object
        .get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| eyre!("fixture array field `{key}` is missing"))
}

fn text_field<'a>(object: &'a Value, key: &str) -> Result<&'a str> {
    object
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| eyre!("fixture string field `{key}` is missing"))
}

fn unsigned_field(object: &Value, key: &str) -> Result<u64> {
    object
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| eyre!("fixture integer field `{key}` is missing"))
}

fn bool_field(object: &Value, key: &str) -> Result<bool> {
    object
        .get(key)
        .and_then(Value::as_bool)
        .ok_or_else(|| eyre!("fixture boolean field `{key}` is missing"))
}

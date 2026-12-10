//! `zinder_source::decode` is the decoder of record.
//!
//! Production code outside that module never decodes consensus bytes through a
//! parsing crate. It names no decode entry point or decode type from one, and
//! every other item it names from one is listed below with the reason it is not
//! decoding.
//!
//! Production code is each workspace member's `src/` tree and `build.rs`, less
//! the items compiled only under `cfg(test)`. Tests, examples, and benches may
//! decode, for example to cross-check the decoder against Zebra.
//!
//! The NU8 pre-release dependencies are stricter: no code outside the decode
//! module, production or test, depends on them or names them.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use eyre::{Result, ensure, eyre};
use toml::Table;

/// The decode module, the only production code that may decode.
const DECODE_MODULE: &[&str] = &[
    "crates/zinder-source/src/decode.rs",
    "crates/zinder-source/src/decode/",
];

/// The private NU8 pre-release backend file, the only production source in the
/// workspace that may name librustzcash pre-release crates directly.
const NU8_BACKEND_SOURCE: &str = "crates/zinder-source/src/decode/nu8.rs";

/// Files in `zinder-source` that may name librustzcash pre-release crates
/// directly: the private `decode::nu8` backend and its unit tests.
const NU8_BACKEND_FILES: &[&str] = &[
    NU8_BACKEND_SOURCE,
    "crates/zinder-source/src/decode/nu8_tests.rs",
];

/// A package whose library can decode consensus bytes.
struct ParsingPackage {
    /// Package name, as a manifest's `package` key or dependency key names it.
    package: &'static str,
    /// Library name code uses when the dependency is not renamed.
    library: &'static str,
}

/// Packages the containment covers.
///
/// List every package whose library parses transactions, blocks, or their
/// parts. Renamed dependencies that resolve to one of these packages are
/// covered automatically under their renamed crate name.
const PARSING_PACKAGES: &[ParsingPackage] = &[
    ParsingPackage {
        package: "zebra-chain",
        library: "zebra_chain",
    },
    ParsingPackage {
        package: "zcash_primitives",
        library: "zcash_primitives",
    },
    ParsingPackage {
        package: "zcash_transparent",
        library: "zcash_transparent",
    },
    ParsingPackage {
        package: "orchard",
        library: "orchard",
    },
    ParsingPackage {
        package: "sapling-crypto",
        library: "sapling_crypto",
    },
];

/// Librustzcash stack packages whose pre-release versions are confined to
/// `zinder_source::decode`.
///
/// Any direct dependency on a pre-release version of one of these packages,
/// under any manifest key or rename, is rejected outside the decode module
/// (in production code or tests).
const LIBRUSTZCASH_STACK_PACKAGES: &[&str] = &[
    "incrementalmerkletree",
    "orchard",
    "sapling-crypto",
    "zcash_address",
    "zcash_encoding",
    "zcash_history",
    "zcash_note_encryption",
    "zcash_primitives",
    "zcash_proofs",
    "zcash_protocol",
    "zcash_script",
    "zcash_transparent",
    "zip32",
];

/// The workspace member that holds the decode module.
const DECODE_MODULE_MEMBER: &str = "crates/zinder-source";

/// Decode types and traits, as paths inside their package. Naming one, or
/// anything under it, is decoding.
const DECODE_ITEMS: &[(&str, &str)] = &[
    ("zebra-chain", "block::Block"),
    ("zebra-chain", "block::Header"),
    ("zebra-chain", "serialization::ZcashDeserialize"),
    ("zebra-chain", "serialization::ZcashDeserializeInto"),
    ("zebra-chain", "transaction::Transaction"),
    ("zebra-chain", "transaction::UnminedTx"),
    ("zcash_primitives", "block::BlockHeader"),
    ("zcash_primitives", "transaction::Transaction"),
    ("zcash_primitives", "transaction::TransactionData"),
];

/// Decode entry points. A parsing-package path with one of these segments is
/// decoding.
const DECODE_FUNCTIONS: &[&str] = &[
    "read",
    "zcash_deserialize",
    "zcash_deserialize_into",
    "zcash_deserialize_external_count",
];

/// Zebra decode names that count as decoding wherever they appear, including
/// trait methods called on a value.
const ZEBRA_DECODE_NAMES: &[&str] = &[
    "ZcashDeserialize",
    "ZcashDeserializeInto",
    "zcash_deserialize",
    "zcash_deserialize_into",
];

/// Items one production source may name from one parsing package. An item
/// also covers the paths below it.
struct AllowedItems {
    source: &'static str,
    package: &'static str,
    items: &'static [&'static str],
    reason: &'static str,
}

const ALLOWED_ITEMS: &[AllowedItems] = &[
    AllowedItems {
        source: "crates/zinder-core/src/commitment_tree_codec.rs",
        package: "zcash_primitives",
        items: &[
            "merkle_tree::HashSer",
            "merkle_tree::read_commitment_tree",
            "merkle_tree::write_commitment_tree",
        ],
        reason: "node tree states are commitment-tree encodings, not transactions or blocks",
    },
    AllowedItems {
        source: "crates/zinder-core/src/commitment_tree_codec.rs",
        package: "orchard",
        items: &["tree::MerkleHashOrchard"],
        reason: "the Orchard commitment-tree node type",
    },
    AllowedItems {
        source: "crates/zinder-core/src/commitment_tree_codec.rs",
        package: "sapling-crypto",
        items: &["Node"],
        reason: "the Sapling commitment-tree node type",
    },
    AllowedItems {
        source: "crates/zinder-source/src/source_transparent_address.rs",
        package: "zebra-chain",
        items: &[
            "amount::Amount",
            "transparent::Address",
            "transparent::Output",
            "transparent::Script",
        ],
        reason: "derives a transparent address from an output script",
    },
    AllowedItems {
        source: "crates/zinder-source/src/source_transparent_address.rs",
        package: "zcash_transparent",
        items: &["address::TransparentAddress", "bundle::TxOut"],
        reason: "derives a transparent address from an output script",
    },
    AllowedItems {
        source: "crates/zinder-source/src/transparent_address.rs",
        package: "zebra-chain",
        items: &[
            "parameters::NetworkKind",
            "serialization::SerializationError",
            "transparent::Address",
        ],
        reason: "parses and encodes transparent address text",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/block_merkle_root.rs",
        package: "zebra-chain",
        items: &[
            "block::Hash",
            "block::Height",
            "block::genesis::regtest_genesis_block",
            "block::merkle::Root",
            "serialization::ZcashSerialize",
            "transparent::Input",
        ],
        reason: "builds test blocks",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/commitment_tree_fixtures.rs",
        package: "zcash_primitives",
        items: &["merkle_tree::HashSer", "merkle_tree::write_commitment_tree"],
        reason: "encodes test tree states",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/commitment_tree_fixtures.rs",
        package: "orchard",
        items: &["tree::MerkleHashOrchard"],
        reason: "encodes test tree states",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/commitment_tree_fixtures.rs",
        package: "sapling-crypto",
        items: &["Node"],
        reason: "encodes test tree states",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/orchard_test_key.rs",
        package: "orchard",
        items: &[
            "Address",
            "keys::FullViewingKey",
            "keys::Scope",
            "keys::SpendingKey",
        ],
        reason: "derives test keys and addresses",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/orchard_test_key.rs",
        package: "zcash_transparent",
        items: &["address::TransparentAddress"],
        reason: "derives test keys and addresses",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/transparent_signer.rs",
        package: "zcash_primitives",
        items: &[
            "transaction::TxVersion",
            "transaction::builder::BuildConfig",
            "transaction::builder::Builder",
            "transaction::builder::BundlePadding",
            "transaction::fees::zip317",
        ],
        reason: "builds and signs test transactions",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/transparent_signer.rs",
        package: "zcash_transparent",
        items: &[
            "address::Script",
            "address::TransparentAddress",
            "builder::TransparentSigningSet",
            "bundle::OutPoint",
            "bundle::TxOut",
            "keys::AccountPrivKey",
            "keys::NonHardenedChildIndex",
        ],
        reason: "builds and signs test transactions",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/transparent_signer.rs",
        package: "orchard",
        items: &["Anchor"],
        reason: "builds and signs test transactions",
    },
    AllowedItems {
        source: "services/zinder-bench/src/rocksdb_tip_replay/fork.rs",
        package: "zebra-chain",
        items: &[
            "block::Hash",
            "block::merkle::Root",
            "serialization::ZcashSerialize",
            "transaction",
        ],
        reason: "rewrites captured blocks into benchmark forks",
    },
    AllowedItems {
        source: "services/zinder-compat-cipherscan/src/lib.rs",
        package: "zebra-chain",
        items: &[
            "amount::Amount",
            "amount::NonNegative",
            "block::Height",
            "parameters::Network",
            "parameters::NetworkUpgrade",
            "parameters::POST_BLOSSOM_POW_TARGET_SPACING",
            "parameters::subsidy",
            "parameters::testnet::RegtestParameters",
            "transparent",
            "work::difficulty::CompactDifficulty",
        ],
        reason: "consensus economics and transparent addresses",
    },
    AllowedItems {
        source: "services/zinder-compat-lightwalletd/src/network_tip_estimate.rs",
        package: "zebra-chain",
        items: &["parameters::NetworkUpgrade"],
        reason: "target block spacing per network upgrade",
    },
];

/// Decode items a source outside the decode module may name, with why it is
/// never part of a Zinder release.
///
/// `only_non_release_members_decode_outside_the_decode_module` checks that no
/// release member lists their packages as a production dependency.
const DECODE_EXCEPTIONS: &[AllowedItems] = &[
    AllowedItems {
        source: "crates/zinder-testkit/src/block_merkle_root.rs",
        package: "zebra-chain",
        items: &[
            "block::Block",
            "serialization::ZcashDeserialize",
            "transaction::Transaction",
        ],
        reason: "edits serialized test blocks; zinder-testkit is only a dev-dependency",
    },
    AllowedItems {
        source: "services/zinder-bench/src/rocksdb_tip_replay/fork.rs",
        package: "zebra-chain",
        items: &[
            "block::Block",
            "serialization::ZcashDeserialize",
            "transaction::Transaction",
        ],
        reason: "rewrites captured blocks in a private benchmark binary",
    },
];

/// Floor for the production sources one scan yields. The workspace holds
/// more than twice this many, so only a missing or emptied tree falls below.
const MINIMUM_PRODUCTION_SOURCES: usize = 250;

#[test]
fn production_code_decodes_only_through_the_decode_module() -> Result<()> {
    let workspace = Workspace::read()?;
    let mut offenders = Vec::new();
    let mut named = BTreeSet::new();
    let mut scanned = 0_usize;
    for member in &workspace.members {
        let crate_names = member.production_crate_names();
        for source in production_sources(&workspace.root, &member.path)? {
            scanned += 1;
            if DECODE_MODULE
                .iter()
                .any(|exempt| source.path.starts_with(exempt))
            {
                continue;
            }
            for (package, path) in parsing_paths(&source.code, &crate_names) {
                if let Some(problem) = path_problem(&source.path, package, &path) {
                    offenders.push(format!("{}: {problem}", source.path));
                }
                named.insert((source.path.clone(), package, path));
            }
            for name in decode_names_outside_exceptions(&source) {
                offenders.push(format!("{}: names `{name}`", source.path));
            }
        }
    }
    ensure!(
        scanned >= MINIMUM_PRODUCTION_SOURCES,
        "scanned {scanned} production sources, expected at least \
         {MINIMUM_PRODUCTION_SOURCES}; the containment test needs the workspace source tree"
    );
    offenders.extend(stale_entries(&named));
    ensure!(
        offenders.is_empty(),
        "only `zinder_source::decode` may decode consensus bytes:\n  {}\n\
         decode through `zinder_source::decode`, list a non-decoding item in \
         ALLOWED_ITEMS with its reason, or remove a stale entry.",
        offenders.join("\n  "),
    );
    Ok(())
}

#[test]
fn only_non_release_members_decode_outside_the_decode_module() -> Result<()> {
    let workspace = Workspace::read()?;
    let exception_members: BTreeSet<&str> = DECODE_EXCEPTIONS
        .iter()
        .filter_map(|exception| workspace.member_of(exception.source))
        .map(|member| member.package.as_str())
        .collect();
    ensure!(
        exception_members.len() == DECODE_EXCEPTIONS.len(),
        "every decode exception must name a source in a distinct workspace member"
    );
    let mut offenders = Vec::new();
    for member in &workspace.members {
        if exception_members.contains(member.package.as_str()) {
            continue;
        }
        for dependency in &member.dependencies {
            if dependency.production && exception_members.contains(dependency.package.as_str()) {
                offenders.push(format!("{} -> {}", member.path, dependency.package));
            }
        }
    }
    ensure!(
        offenders.is_empty(),
        "these members list a package that decodes outside the decode module as a \
         production dependency:\n  {}",
        offenders.join("\n  "),
    );
    Ok(())
}

#[test]
fn only_the_decode_module_uses_the_nu8_prerelease_dependencies() -> Result<()> {
    let workspace = Workspace::read()?;
    let (mut offenders, decode_member_crate_names) =
        nu8_prerelease_manifest_offenders(&workspace.members);
    ensure!(
        !decode_member_crate_names.is_empty(),
        "{DECODE_MODULE_MEMBER} lists no librustzcash pre-release dependency; update this test"
    );
    let mut files = Vec::new();
    collect_rust_sources(&workspace.root.join(DECODE_MODULE_MEMBER), &mut files)?;
    for file in files {
        let path = relative_path(&workspace.root, &file)?;
        let source = fs::read_to_string(&file)?;
        if !NU8_BACKEND_FILES.contains(&path.as_str()) {
            offenders.extend(decode_member_source_offenders(
                &path,
                &source,
                &decode_member_crate_names,
            ));
        }
        if path == NU8_BACKEND_SOURCE {
            offenders.extend(nu8_backend_boundary_offenders(
                &path,
                &source,
                &decode_member_crate_names,
            ));
        } else if DECODE_MODULE.iter().any(|exempt| path.starts_with(exempt)) {
            offenders.extend(decode_sibling_public_api_offenders(
                &path,
                &source,
                &decode_member_crate_names,
            ));
        }
    }
    ensure!(
        offenders.is_empty(),
        "only `zinder_source::decode::nu8` may use librustzcash pre-release dependencies, \
         and no pre-release type may escape through `zinder-source`'s public API:\n  {}",
        offenders.join("\n  "),
    );
    Ok(())
}

#[test]
fn decode_module_cannot_export_nu8_prerelease_types_through_public_api() -> Result<()> {
    let prerelease_crates = vec![
        "zcash_primitives_nu8".to_owned(),
        "zcash_protocol_nu8".to_owned(),
    ];

    // Direct re-export of a pre-release type in `decode.rs` (first review probe).
    let decode_reexport = "pub use zcash_protocol_nu8::consensus::BranchId as Nu8BranchId;";
    let decode_path = "crates/zinder-source/src/decode.rs";
    ensure!(
        !decode_member_source_offenders(decode_path, decode_reexport, &prerelease_crates)
            .is_empty()
            && !decode_sibling_public_api_offenders(
                decode_path,
                decode_reexport,
                &prerelease_crates,
            )
            .is_empty(),
        "expected direct pre-release re-export in decode.rs to fail both checks"
    );

    // Re-exporting or exposing `nu8`, a `nu8`-imported alias, or a private type
    // alias chain rooted in `nu8` from a sibling decode module.
    for (label, source) in [
        ("pub mod nu8", "pub mod nu8;"),
        ("pub use nu8", "pub use nu8::Nu8BranchId;"),
        ("pub(crate) use nu8", "pub(crate) use nu8::Nu8Transaction;"),
        (
            "private type alias re-exported as pub type (final review probe)",
            "type TransactionRepresentation = nu8::Nu8Transaction;\n\
             pub type PreviewTransaction = TransactionRepresentation;",
        ),
        (
            "multi-hop private alias and use-as chain",
            "use nu8::Nu8Transaction as StepOne;\n\
             type StepTwo = StepOne;\n\
             use self::StepTwo as StepThree;\n\
             type StepFour = StepThree;\n\
             pub type Leak = StepFour;",
        ),
        (
            "pub fn returning nu8 alias",
            "use super::nu8::Nu8BranchId;\n\
             impl DecodedTransaction { pub fn branch(&self) -> Nu8BranchId { todo!() } }",
        ),
        (
            "pub struct field with private alias to nu8",
            "type HiddenTx = super::nu8::Nu8Transaction;\n\
             pub struct Leak { pub tx: HiddenTx }",
        ),
        (
            "pub enum variant with nu8 alias",
            "use super::nu8::Nu8BranchId;\n\
             pub enum Leak { Branch(Nu8BranchId) }",
        ),
    ] {
        let found = decode_sibling_public_api_offenders(
            "crates/zinder-source/src/decode/transaction.rs",
            source,
            &prerelease_crates,
        );
        ensure!(
            !found.is_empty(),
            "expected `{label}` to fail public-API containment, got {found:?}"
        );
    }

    // Legitimate private use of `nu8` inside method bodies and private enums
    // must pass cleanly.
    let valid_sibling = "use super::nu8::{self, Nu8Transaction};\n\
                         enum LibraryTransaction { Nu8(Nu8Transaction) }\n\
                         pub struct DecodedTransaction { inner: LibraryTransaction }\n\
                         impl DecodedTransaction {\n\
                             pub fn ok(&self) -> u32 { let _ = nu8::V7_HEADER; 0 }\n\
                         }";
    let valid_offenders = decode_sibling_public_api_offenders(
        "crates/zinder-source/src/decode/transaction.rs",
        valid_sibling,
        &prerelease_crates,
    );
    ensure!(
        valid_offenders.is_empty(),
        "expected private nu8 usage inside decode sibling to pass, got {valid_offenders:?}"
    );
    Ok(())
}

#[test]
fn nu8_backend_cannot_expose_prerelease_types_at_pub_super() -> Result<()> {
    let prerelease_crates = vec![
        "zcash_primitives_nu8".to_owned(),
        "zcash_protocol_nu8".to_owned(),
    ];
    let imports = "use zcash_primitives_nu8::transaction::Transaction as Nu8LibraryTransaction;\n\
                   use zcash_protocol_nu8::consensus::BranchId as Nu8BranchId;\n";

    for (label, snippet) in [
        (
            "bare pub re-export",
            "pub use zcash_protocol_nu8::consensus::BranchId as ExportedBranch;",
        ),
        ("pub(crate) fn", "pub(crate) fn branch() -> u32 { 0 }"),
        (
            "pub(super) type alias to pre-release transaction",
            "pub(super) type Nu8Transaction = Nu8LibraryTransaction;",
        ),
        (
            "pub(super) type via private alias chain",
            "type Hidden = Nu8LibraryTransaction;\n\
             pub(super) type Nu8Transaction = Hidden;",
        ),
        (
            "pub(super) tuple field exposing pre-release type",
            "pub(super) struct Nu8Transaction(pub(super) Nu8LibraryTransaction);",
        ),
        (
            "pub(super) struct generic default exposing pre-release type",
            "pub(super) struct Wrapper<T = Nu8BranchId>(std::marker::PhantomData<T>);",
        ),
        (
            "pub(super) fn returning pre-release type",
            "pub(super) fn raw() -> Nu8LibraryTransaction { todo!() }",
        ),
        (
            "pub(super) const with pre-release type",
            "pub(super) const BRANCH: Nu8BranchId = Nu8BranchId::Nu8;",
        ),
    ] {
        let source = format!("{imports}{snippet}");
        let found = nu8_backend_boundary_offenders(NU8_BACKEND_SOURCE, &source, &prerelease_crates);
        ensure!(
            !found.is_empty(),
            "expected `{label}` in nu8.rs to fail boundary containment, got {found:?}"
        );
    }

    // Opaque newtype with private field and u32 const initialized from a
    // pre-release constant must pass cleanly.
    let valid_backend = format!(
        "{imports}\
         pub(super) const V7_VERSION_GROUP_ID: u32 = zcash_protocol_nu8::constants::V7_VERSION_GROUP_ID;\n\
         pub(super) struct Nu8Transaction(Nu8LibraryTransaction);\n\
         pub(super) fn ok_internal(_tx: &Nu8Transaction) -> u32 {{ 0 }}"
    );
    let valid_offenders =
        nu8_backend_boundary_offenders(NU8_BACKEND_SOURCE, &valid_backend, &prerelease_crates);
    ensure!(
        valid_offenders.is_empty(),
        "expected opaque newtype and primitive const in nu8.rs to pass, got {valid_offenders:?}"
    );
    Ok(())
}

#[test]
fn renamed_nu8_prerelease_dependency_outside_decode_module_is_rejected() -> Result<()> {
    let root: Table = r#"
        [workspace.dependencies]
        zcash_primitives_nu8 = { package = "zcash_primitives", version = "=0.32.0-pre.0" }
        zcash_protocol_nu8 = { package = "zcash_protocol", version = "=0.12.0-pre.0" }
        inherited_preview_orchard = { package = "orchard", version = "=0.17.0-pre.0" }
    "#
    .parse()?;
    let workspace_dependencies = root
        .get("workspace")
        .and_then(|workspace| workspace.get("dependencies"))
        .and_then(toml::Value::as_table)
        .ok_or_else(|| eyre!("the fixture has no workspace dependencies"))?;
    let decode_manifest: Table = r#"
        [dependencies]
        zcash_primitives_nu8.workspace = true
        zcash_protocol_nu8.workspace = true
        renamed_inside_source = { package = "zcash_transparent", version = "=0.13.0-pre.0" }
    "#
    .parse()?;
    let core_manifest: Table = r#"
        [dependencies]
        zcash_protocol = "0.11.0"
        preview_protocol = { package = "zcash_protocol", version = "=0.12.0-pre.0" }
        inherited_preview_orchard.workspace = true
    "#
    .parse()?;
    let members = vec![
        Member {
            path: DECODE_MODULE_MEMBER.to_owned(),
            package: "zinder-source".to_owned(),
            dependencies: dependencies(&decode_manifest, workspace_dependencies),
        },
        Member {
            path: "crates/zinder-core".to_owned(),
            package: "zinder-core".to_owned(),
            dependencies: dependencies(&core_manifest, workspace_dependencies),
        },
    ];

    let (offenders, decode_crate_names) = nu8_prerelease_manifest_offenders(&members);
    ensure!(
        offenders
            .iter()
            .any(|offender| offender.contains("crates/zinder-core")
                && offender.contains("preview_protocol")
                && offender.contains("zcash_protocol")),
        "expected renamed zcash_protocol pre-release on zinder-core to fail, got {offenders:?}"
    );
    ensure!(
        offenders
            .iter()
            .any(|offender| offender.contains("crates/zinder-core")
                && offender.contains("inherited_preview_orchard")
                && offender.contains("orchard")),
        "expected workspace-inherited orchard pre-release on zinder-core to fail, got {offenders:?}"
    );
    ensure!(
        offenders.len() == 2,
        "stable zcash_protocol 0.11.0 must not be flagged, got {offenders:?}"
    );
    let source_offenders = decode_member_source_offenders(
        "crates/zinder-source/src/lib.rs",
        "pub use renamed_inside_source::bundle::TxOut;",
        &decode_crate_names,
    );
    ensure!(
        source_offenders.len() == 1 && source_offenders[0].contains("renamed_inside_source"),
        "expected renamed pre-release identifier outside decode/ to fail, got {source_offenders:?}"
    );
    Ok(())
}

#[test]
fn the_dependency_scan_reads_every_manifest_form() -> Result<()> {
    let root: Table = r#"
        [workspace.dependencies]
        sapling = { package = "sapling-crypto", version = "0.9.0" }
    "#
    .parse()?;
    let workspace_dependencies = root
        .get("workspace")
        .and_then(|workspace| workspace.get("dependencies"))
        .and_then(toml::Value::as_table)
        .ok_or_else(|| eyre!("the fixture has no workspace dependencies"))?;
    let manifest: Table = r#"
        [dependencies]
        "zebra-chain" = "17.0.0"
        chain = { package = "zebra-chain", version = "17.0.0" }
        unrelated = "1"

        [dependencies.zcash_primitives]
        version = "0.31.1"

        [target.'cfg(unix)'.build-dependencies]
        sapling.workspace = true

        [dev-dependencies]
        orchard = "0.16.0"
        zcash_primitives_nu8 = { package = "zcash_primitives", version = "=0.32.0-pre.0" }
    "#
    .parse()?;

    let found: BTreeSet<(String, String, Option<String>, bool)> =
        dependencies(&manifest, workspace_dependencies)
            .into_iter()
            .filter_map(|dependency| {
                let parsing = parsing_package(&dependency.package)?;
                let crate_name = dependency.crate_name(parsing);
                Some((
                    dependency.package,
                    crate_name,
                    dependency.version,
                    dependency.production,
                ))
            })
            .collect();
    let expected: BTreeSet<(String, String, Option<String>, bool)> = [
        ("zebra-chain", "zebra_chain", Some("17.0.0"), true),
        ("zebra-chain", "chain", Some("17.0.0"), true),
        ("zcash_primitives", "zcash_primitives", Some("0.31.1"), true),
        ("sapling-crypto", "sapling", Some("0.9.0"), true),
        ("orchard", "orchard", Some("0.16.0"), false),
        (
            "zcash_primitives",
            "zcash_primitives_nu8",
            Some("=0.32.0-pre.0"),
            false,
        ),
    ]
    .into_iter()
    .map(|(package, crate_name, version, production)| {
        (
            package.to_owned(),
            crate_name.to_owned(),
            version.map(str::to_owned),
            production,
        )
    })
    .collect();
    ensure!(
        found == expected,
        "resolved {found:?}, expected {expected:?}"
    );
    Ok(())
}

#[test]
fn the_source_scan_resolves_imports_and_skips_test_items() -> Result<()> {
    let crate_names = vec![("zebra-chain", "zc".to_owned())];
    let code = production_code(
        "use zc::{block::{self, Hash as H}, serialization::*};\n\
         // use zc::transaction::Transaction;\n\
         /* zc::transaction::Transaction */\n\
         fn f() { let _ = \"zc::block::Block\"; let _ = zc::parameters::NetworkKind::Mainnet; }\n\
         fn g<'a>() { let _ = H::from([0; 32]); let _ = block::Height(1); }\n\
         #[cfg(test)]\n\
         mod tests { use zc::work::Work; fn g() { let _ = '{'; } }\n\
         #[cfg(all(unix, test))] use zc::amount::Amount;\n",
    );
    let found: BTreeSet<String> = parsing_paths(&code, &crate_names)
        .into_iter()
        .map(|(_, path)| path)
        .collect();
    let expected: BTreeSet<String> = [
        "block",
        "block::Hash",
        "serialization::*",
        "parameters::NetworkKind::Mainnet",
        "block::Hash::from",
        "block::Height",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    ensure!(found == expected, "found {found:?}, expected {expected:?}");

    let declarations = test_module_declarations(
        "#[cfg(test)]\n#[path = \"x_tests.rs\"]\nmod tests;\n#[cfg(test)] pub(crate) mod y;",
    );
    let expected_declarations = vec![
        ("tests".to_owned(), Some("x_tests.rs".to_owned())),
        ("y".to_owned(), None),
    ];
    ensure!(
        declarations == expected_declarations,
        "found {declarations:?}, expected {expected_declarations:?}"
    );
    Ok(())
}

/// Returns why `path`, named from `package` in `source`, breaks the
/// containment, or `None` when it is allowed.
fn path_problem(source: &str, package: &str, path: &str) -> Option<String> {
    if path.ends_with('*') {
        return Some(format!("imports all of `{package}` `{path}`"));
    }
    let covered_by = |entries: &[AllowedItems]| {
        entries.iter().any(|entry| {
            entry.source == source
                && entry.package == package
                && entry.items.iter().any(|allowed| covers(allowed, path))
        })
    };
    let decodes = DECODE_ITEMS.iter().any(|(decode_package, decode_item)| {
        *decode_package == package && covers(decode_item, path)
    }) || path
        .split("::")
        .any(|segment| DECODE_FUNCTIONS.contains(&segment));
    if decodes {
        return (!covered_by(DECODE_EXCEPTIONS))
            .then(|| format!("decodes through `{package}` `{path}`"));
    }
    (!covered_by(ALLOWED_ITEMS)).then(|| format!("names unlisted `{package}` `{path}`"))
}

/// Whether `allowed` is `path` or a module or type `path` sits under.
fn covers(allowed: &str, path: &str) -> bool {
    path == allowed
        || path
            .strip_prefix(allowed)
            .is_some_and(|rest| rest.starts_with("::"))
}

/// Zebra decode names in `source`, unless a decode exception covers it.
fn decode_names_outside_exceptions(source: &ProductionSource) -> Vec<&'static str> {
    if DECODE_EXCEPTIONS
        .iter()
        .any(|exception| exception.source == source.path)
    {
        return Vec::new();
    }
    let identifiers: BTreeSet<&str> = source
        .code
        .split(|character: char| !is_identifier_character(character))
        .collect();
    ZEBRA_DECODE_NAMES
        .iter()
        .copied()
        .filter(|name| identifiers.contains(name))
        .collect()
}

/// Allow-list items their source no longer names.
fn stale_entries(named: &BTreeSet<(String, &'static str, String)>) -> Vec<String> {
    let mut stale = Vec::new();
    for entry in ALLOWED_ITEMS.iter().chain(DECODE_EXCEPTIONS) {
        for allowed in entry.items {
            let used = named.iter().any(|(source, package, path)| {
                source == entry.source && *package == entry.package && covers(allowed, path)
            });
            if !used {
                stale.push(format!(
                    "{}: stale entry `{}` `{allowed}` ({})",
                    entry.source, entry.package, entry.reason
                ));
            }
        }
    }
    stale
}

/// Checks every workspace member's resolved direct dependency edges for
/// pre-release versions of librustzcash packages, under any manifest key.
///
/// Returns `(offenders, decode_member_crate_names)`.
fn nu8_prerelease_manifest_offenders(members: &[Member]) -> (Vec<String>, Vec<String>) {
    let mut offenders = Vec::new();
    let mut decode_member_crate_names = Vec::new();
    for member in members {
        for dependency in &member.dependencies {
            if !is_nu8_prerelease_dependency(dependency) {
                continue;
            }
            if member.path == DECODE_MODULE_MEMBER {
                decode_member_crate_names.push(dependency.key.replace('-', "_"));
            } else {
                let version = dependency.version.as_deref().unwrap_or("<unspecified>");
                offenders.push(format!(
                    "{} lists `{}` (resolves to `{} {version}`)",
                    member.path, dependency.key, dependency.package
                ));
            }
        }
    }
    (offenders, decode_member_crate_names)
}

/// Checks a Rust source file inside `zinder-source` (outside `decode/nu8.rs`
/// and `decode/nu8_tests.rs`) for any identifier naming a librustzcash
/// pre-release crate.
fn decode_member_source_offenders(
    path: &str,
    source: &str,
    decode_member_crate_names: &[String],
) -> Vec<String> {
    let code = mask(source, Literals::Blank);
    let identifiers: BTreeSet<&str> = code
        .split(|character: char| !is_identifier_character(character))
        .collect();
    decode_member_crate_names
        .iter()
        .filter(|crate_name| identifiers.contains(crate_name.as_str()))
        .map(|crate_name| format!("{path} names `{crate_name}`"))
        .collect()
}

/// Checks that `decode/nu8.rs` production code declares no bare `pub` or
/// `pub(crate)` item, keeping every backend symbol private or `pub(super)`.
/// Visibility scope matched by [`visible_declaration_spans`].
#[derive(Clone, Copy, Eq, PartialEq)]
enum VisibilityScope {
    /// Bare `pub` and `pub(crate)`.
    PublicOrCrate,
    /// Any `pub(...)` visibility (including `pub(super)` and `pub(in ...)`).
    AnyPub,
}

/// Checks that `decode/nu8.rs` declares no bare `pub` or `pub(crate)` item and
/// that no `pub(super)` boundary declaration exposes a pre-release type.
///
/// Keeping every pre-release type behind opaque private-field wrappers inside
/// `decode/nu8.rs` ensures `rustc` itself blocks re-exporting pre-release types
/// through any chain of private type aliases in sibling modules.
fn nu8_backend_boundary_offenders(
    path: &str,
    source: &str,
    decode_member_crate_names: &[String],
) -> Vec<String> {
    let code = production_code(source);
    let mut offenders: Vec<String> =
        visible_declaration_spans(&code, VisibilityScope::PublicOrCrate)
            .into_iter()
            .map(|span| {
                let preview = span
                    .split_whitespace()
                    .take(4)
                    .collect::<Vec<_>>()
                    .join(" ");
                format!("{path} declares `{preview}` outside `pub(super)`")
            })
            .collect();

    let seeds: BTreeSet<String> = decode_member_crate_names.iter().cloned().collect();
    let tainted = tainted_names_from_code(&code, &seeds);
    for span in visible_declaration_spans(&code, VisibilityScope::AnyPub) {
        let identifiers: BTreeSet<&str> = span
            .split(|character: char| !is_identifier_character(character))
            .collect();
        for name in &tainted {
            if identifiers.contains(name.as_str()) {
                offenders.push(format!(
                    "{path} exposes pre-release symbol `{name}` across `decode::nu8`'s boundary"
                ));
            }
        }
    }
    offenders
}

/// Checks that a decode-module file outside `decode/nu8.rs` exposes no
/// pre-release types through `pub` or `pub(crate)` declarations.
///
/// Follows private `use` imports and private `type` alias chains to fixed point
/// starting from `nu8` and every librustzcash pre-release crate, then flags any
/// `pub` or `pub(crate)` item, field, enum variant, or re-export naming a
/// tainted symbol.
fn decode_sibling_public_api_offenders(
    path: &str,
    source: &str,
    decode_member_crate_names: &[String],
) -> Vec<String> {
    let code = production_code(source);
    let mut seeds: BTreeSet<String> = decode_member_crate_names.iter().cloned().collect();
    seeds.insert("nu8".to_owned());
    let forbidden = tainted_names_from_code(&code, &seeds);

    let mut offenders = Vec::new();
    for span in visible_declaration_spans(&code, VisibilityScope::PublicOrCrate) {
        let identifiers: BTreeSet<&str> = span
            .split(|character: char| !is_identifier_character(character))
            .collect();
        for name in &forbidden {
            if identifiers.contains(name.as_str()) {
                offenders.push(format!(
                    "{path} exposes `{name}` in a `pub`/`pub(crate)` declaration"
                ));
            }
        }
    }
    offenders
}

/// Computes the fixed-point set of names in `code` that transitively refer to
/// `seeds` through `use` declarations and `type` aliases.
fn tainted_names_from_code(code: &str, seeds: &BTreeSet<String>) -> BTreeSet<String> {
    let mut tainted = seeds.clone();
    let type_aliases = type_alias_targets(code);
    loop {
        let before = tainted.len();
        for statement in code.split_inclusive(';') {
            let Some(start) = use_keyword(statement) else {
                continue;
            };
            let tree = statement[start + "use".len()..].trim_end_matches(';');
            for import in expand_use_tree(&[], tree) {
                if import
                    .path
                    .split("::")
                    .any(|segment| tainted.contains(segment))
                    && let Some(local_name) = import.local_name
                {
                    tainted.insert(local_name);
                }
            }
        }
        for (alias_name, target) in &type_aliases {
            if target
                .split(|character: char| !is_identifier_character(character))
                .any(|segment| tainted.contains(segment))
            {
                tainted.insert((*alias_name).to_owned());
            }
        }
        if tainted.len() == before {
            break;
        }
    }
    tainted
}

/// Extracts `(alias_name, target_slice)` pairs from `type Name... = Target;`
/// declarations in `code`.
fn type_alias_targets(code: &str) -> Vec<(&str, &str)> {
    let mut aliases = Vec::new();
    for statement in code.split_inclusive(';') {
        let Some(type_pos) = keyword_position(statement, "type") else {
            continue;
        };
        let rest = &statement[type_pos + "type".len()..];
        let Some((lhs, rhs)) = rest.split_once('=') else {
            continue;
        };
        let Some(alias_name) = lhs
            .split(|character: char| !is_identifier_character(character))
            .find(|token| !token.is_empty())
        else {
            continue;
        };
        aliases.push((alias_name, rhs.trim_end_matches(';')));
    }
    aliases
}

/// Finds the byte offset of standalone keyword `word` in `text`.
fn keyword_position(text: &str, word: &str) -> Option<usize> {
    text.match_indices(word).map(|(pos, _)| pos).find(|pos| {
        let preceded =
            *pos > 0 && is_identifier_character(text[..*pos].chars().next_back().unwrap_or(' '));
        let followed = text[*pos + word.len()..]
            .chars()
            .next()
            .is_some_and(is_identifier_character);
        !preceded && !followed
    })
}

/// Extracts each visible declaration span matching `scope` in `code`.
///
/// `use` and `type` spans run through `;`, `const` and `static` spans run
/// through their type before `=`, `struct` spans cover their header before `(`
/// or `{` (so private fields are excluded while any visible field is scanned
/// via its own `pub` keyword), `enum` and `trait` spans include their braced
/// body, and other declarations run through their signature before `{`, `}`,
/// `;`, `,`, or `)`.
fn visible_declaration_spans(code: &str, scope: VisibilityScope) -> Vec<&str> {
    let bytes = code.as_bytes();
    let mut spans = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        let Some(found) = code[offset..].find("pub") else {
            break;
        };
        let start = offset + found;
        let after_pub = start + "pub".len();
        let preceded =
            start > 0 && is_identifier_character(code[..start].chars().next_back().unwrap_or(' '));
        let followed = code[after_pub..]
            .chars()
            .next()
            .is_some_and(is_identifier_character);
        if preceded || followed {
            offset = after_pub;
            continue;
        }
        let Some(after_visibility) = after_matching_visibility(code, after_pub, scope) else {
            offset = after_pub;
            continue;
        };
        let end = declaration_span_end(code, after_visibility);
        spans.push(&code[start..end]);
        offset = after_visibility;
    }
    spans
}

/// Returns the byte offset after `pub` / `pub(...)` when it matches `scope`.
fn after_matching_visibility(
    code: &str,
    after_pub: usize,
    scope: VisibilityScope,
) -> Option<usize> {
    let rest = &code[after_pub..];
    let trimmed_offset = rest.len() - rest.trim_start().len();
    let pos = after_pub + trimmed_offset;
    if !code[pos..].starts_with('(') {
        return Some(pos);
    }
    let close = code[pos..].find(')')?;
    let inside = code[pos + 1..pos + close].trim();
    match scope {
        VisibilityScope::PublicOrCrate => (inside == "crate").then_some(pos + close + 1),
        VisibilityScope::AnyPub => Some(pos + close + 1),
    }
}

/// Finds the end offset of a declaration starting at `start`.
fn declaration_span_end(code: &str, start: usize) -> usize {
    let kind = leading_declaration_keyword(&code[start..]);
    if matches!(kind, Some("use" | "type")) {
        return code[start..]
            .find(';')
            .map_or(code.len(), |end| start + end + 1);
    }
    if matches!(kind, Some("enum" | "trait")) {
        return braced_body_end(code, start);
    }
    let stop_at_equals = matches!(kind, Some("const" | "static"));
    let stop_at_paren = kind == Some("struct");
    let mut paren_depth = 0_u32;
    let mut angle_depth = 0_u32;
    let mut bracket_depth = 0_u32;
    for (rel, ch) in code[start..].char_indices() {
        let top_level = paren_depth == 0 && angle_depth == 0 && bracket_depth == 0;
        if top_level
            && ((stop_at_equals && ch == '=')
                || (stop_at_paren && ch == '(')
                || matches!(ch, '{' | '}' | ';' | ',' | ')'))
        {
            return start + rel + ch.len_utf8();
        }
        match ch {
            '(' => paren_depth += 1,
            ')' if paren_depth > 0 => paren_depth -= 1,
            '<' => angle_depth += 1,
            '>' if angle_depth > 0 => angle_depth -= 1,
            '[' => bracket_depth += 1,
            ']' if bracket_depth > 0 => bracket_depth -= 1,
            _ => {}
        }
    }
    code.len()
}

/// First declaration keyword after optional `async`/`unsafe`/`default`/`extern`.
///
/// Treats `const fn` as `"fn"` and `const NAME: Type = ...` as `"const"`.
fn leading_declaration_keyword(rest: &str) -> Option<&str> {
    let mut tokens = rest
        .split(|character: char| !is_identifier_character(character))
        .filter(|token| !token.is_empty())
        .skip_while(|token| matches!(*token, "async" | "unsafe" | "default" | "extern"));
    let first = tokens.next()?;
    if first == "const" && tokens.next() == Some("fn") {
        return Some("fn");
    }
    Some(first)
}

/// Finds the byte offset just past the closing `}` of the first braced block
/// starting at or after `start`.
fn braced_body_end(code: &str, start: usize) -> usize {
    let mut depth = 0_u32;
    for (rel, ch) in code[start..].char_indices() {
        match ch {
            '{' => depth += 1,
            '}' if depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    return start + rel + 1;
                }
            }
            ';' if depth == 0 => return start + rel + 1,
            _ => {}
        }
    }
    code.len()
}

/// Whether `dependency` resolves to a pre-release version of any package in
/// [`LIBRUSTZCASH_STACK_PACKAGES`].
fn is_nu8_prerelease_dependency(dependency: &Dependency) -> bool {
    LIBRUSTZCASH_STACK_PACKAGES.contains(&dependency.package.as_str())
        && dependency
            .version
            .as_deref()
            .is_some_and(is_prerelease_version)
}

/// Whether a Cargo version requirement names a pre-release (for example
/// `=0.32.0-pre.0` or `0.17.0-alpha.1`).
fn is_prerelease_version(requirement: &str) -> bool {
    requirement.split(',').any(|clause| {
        let trimmed = clause
            .trim()
            .trim_start_matches(['=', '^', '~', '>', '<', ' ']);
        let without_build = trimmed.split('+').next().unwrap_or(trimmed);
        without_build.contains('-')
    })
}

fn parsing_package(package: &str) -> Option<&'static ParsingPackage> {
    PARSING_PACKAGES
        .iter()
        .find(|parsing| parsing.package == package)
}

/// The workspace root and its members.
struct Workspace {
    root: PathBuf,
    members: Vec<Member>,
}

/// One workspace member and its dependencies.
struct Member {
    /// Directory relative to the workspace root.
    path: String,
    /// Package name.
    package: String,
    dependencies: Vec<Dependency>,
}

/// One dependency entry of a member manifest.
struct Dependency {
    /// The key the manifest lists it under.
    key: String,
    /// The package it resolves to, after renames and workspace inheritance.
    package: String,
    /// The version requirement it resolves to, after workspace inheritance.
    version: Option<String>,
    /// Whether it reaches builds outside tests: a normal or build dependency,
    /// including a target-specific one.
    production: bool,
}

impl Dependency {
    /// The crate name code uses for this dependency.
    fn crate_name(&self, parsing: &ParsingPackage) -> String {
        if self.key == self.package {
            parsing.library.to_owned()
        } else {
            self.key.replace('-', "_")
        }
    }
}

impl Workspace {
    fn read() -> Result<Self> {
        let root = workspace_root()?;
        let manifest = read_manifest(&root.join("Cargo.toml"))?;
        let workspace = manifest
            .get("workspace")
            .and_then(toml::Value::as_table)
            .ok_or_else(|| eyre!("the root manifest has no [workspace] table"))?;
        let no_dependencies = Table::new();
        let workspace_dependencies = workspace
            .get("dependencies")
            .and_then(toml::Value::as_table)
            .unwrap_or(&no_dependencies);
        let mut members = Vec::new();
        for member_path in workspace
            .get("members")
            .and_then(toml::Value::as_array)
            .ok_or_else(|| eyre!("the root manifest lists no workspace members"))?
            .iter()
            .filter_map(toml::Value::as_str)
        {
            let member_manifest = read_manifest(&root.join(member_path).join("Cargo.toml"))?;
            let package = member_manifest
                .get("package")
                .and_then(|package| package.get("name"))
                .and_then(toml::Value::as_str)
                .ok_or_else(|| eyre!("{member_path}/Cargo.toml has no package name"))?
                .to_owned();
            members.push(Member {
                path: member_path.to_owned(),
                package,
                dependencies: dependencies(&member_manifest, workspace_dependencies),
            });
        }
        ensure!(
            members
                .iter()
                .any(|member| member.path.starts_with("tools/")),
            "the workspace scan must include the tools/ members"
        );
        Ok(Self { root, members })
    }

    fn member_of(&self, source: &str) -> Option<&Member> {
        self.members
            .iter()
            .find(|member| source.starts_with(&format!("{}/", member.path)))
    }
}

impl Member {
    /// Parsing packages and the crate names production code uses for them.
    fn production_crate_names(&self) -> Vec<(&'static str, String)> {
        self.dependencies
            .iter()
            .filter(|dependency| dependency.production)
            .filter_map(|dependency| {
                let parsing = parsing_package(&dependency.package)?;
                Some((parsing.package, dependency.crate_name(parsing)))
            })
            .collect()
    }
}

fn read_manifest(path: &Path) -> Result<Table> {
    Ok(fs::read_to_string(path)?.parse::<Table>()?)
}

/// Every dependency entry in a manifest: `[dependencies]`,
/// `[build-dependencies]`, `[dev-dependencies]`, and their target-specific
/// forms.
fn dependencies(manifest: &Table, workspace_dependencies: &Table) -> Vec<Dependency> {
    let mut tables = vec![manifest];
    if let Some(targets) = manifest.get("target").and_then(toml::Value::as_table) {
        tables.extend(targets.values().filter_map(toml::Value::as_table));
    }
    let mut found = Vec::new();
    for table in tables {
        for (kind, production) in [
            ("dependencies", true),
            ("build-dependencies", true),
            ("dev-dependencies", false),
        ] {
            let Some(entries) = table.get(kind).and_then(toml::Value::as_table) else {
                continue;
            };
            for (key, specification) in entries {
                found.push(Dependency {
                    key: key.clone(),
                    package: dependency_package(key, specification, workspace_dependencies),
                    version: dependency_version(key, specification, workspace_dependencies),
                    production,
                });
            }
        }
    }
    found
}

/// The resolved manifest declaration for a dependency entry, following
/// `workspace = true` inheritance when set.
fn resolved_dependency_declaration<'a>(
    key: &str,
    specification: &'a toml::Value,
    workspace_dependencies: &'a Table,
) -> Option<&'a toml::Value> {
    let inherits = specification
        .get("workspace")
        .and_then(toml::Value::as_bool)
        .unwrap_or(false);
    if inherits {
        workspace_dependencies.get(key)
    } else {
        Some(specification)
    }
}

/// The package a dependency entry resolves to.
fn dependency_package(
    key: &str,
    specification: &toml::Value,
    workspace_dependencies: &Table,
) -> String {
    resolved_dependency_declaration(key, specification, workspace_dependencies)
        .and_then(|declaration| declaration.get("package"))
        .and_then(toml::Value::as_str)
        .unwrap_or(key)
        .to_owned()
}

/// The version requirement a dependency entry resolves to.
fn dependency_version(
    key: &str,
    specification: &toml::Value,
    workspace_dependencies: &Table,
) -> Option<String> {
    let declaration = resolved_dependency_declaration(key, specification, workspace_dependencies)?;
    declaration
        .as_str()
        .or_else(|| declaration.get("version").and_then(toml::Value::as_str))
        .map(str::to_owned)
}

/// One name a `use` declaration brings into scope.
struct Import {
    path: String,
    /// The name it binds, absent for `as _` and globs.
    local_name: Option<String>,
}

/// A local name bound to a parsing-package path.
struct Alias {
    local_name: String,
    package: &'static str,
    path: String,
}

/// Paths code names from a parsing package, as `(package, path inside the
/// package)`. Imported names and module aliases resolve to their full path.
fn parsing_paths(
    code: &str,
    crate_names: &[(&'static str, String)],
) -> Vec<(&'static str, String)> {
    let mut aliases = Vec::new();
    let mut paths = Vec::new();
    let mut rest = String::new();
    for statement in code.split_inclusive(';') {
        let Some(start) = use_keyword(statement) else {
            rest.push_str(statement);
            continue;
        };
        rest.push_str(&statement[..start]);
        let tree = statement[start + "use".len()..].trim_end_matches(';');
        for import in expand_use_tree(&[], tree) {
            let Some((package, path)) = resolve(&import.path, crate_names, &aliases) else {
                continue;
            };
            if let Some(local_name) = import.local_name {
                aliases.push(Alias {
                    local_name,
                    package,
                    path: path.clone(),
                });
            }
            paths.push((package, path));
        }
    }
    paths.extend(
        inline_paths(&rest)
            .iter()
            .filter_map(|path| resolve(path, crate_names, &aliases)),
    );
    paths
}

/// Resolves a path whose root is a parsing crate or an alias of one.
fn resolve(
    path: &str,
    crate_names: &[(&'static str, String)],
    aliases: &[Alias],
) -> Option<(&'static str, String)> {
    let (root, below) = path.split_once("::").unwrap_or((path, ""));
    if let Some((package, _)) = crate_names.iter().find(|(_, name)| name == root) {
        let inside = if below.is_empty() { "*" } else { below };
        return Some((package, inside.to_owned()));
    }
    let alias = aliases
        .iter()
        .rev()
        .find(|alias| alias.local_name == root)?;
    let full = if below.is_empty() {
        alias.path.clone()
    } else {
        format!("{}::{below}", alias.path)
    };
    Some((alias.package, full))
}

/// The offset of the `use` keyword that starts the declaration ending
/// `statement`, if it is one.
fn use_keyword(statement: &str) -> Option<usize> {
    statement
        .rmatch_indices("use")
        .map(|(start, _)| start)
        .find(|start| {
            let before = statement[..*start].chars().next_back();
            let after = statement[start + "use".len()..].chars().next();
            !before.is_some_and(is_identifier_character)
                && after.is_some_and(|next| next.is_whitespace() || next == ':')
        })
}

/// Expands a `use` tree into the paths and names it imports.
fn expand_use_tree(prefix: &[&str], tree: &str) -> Vec<Import> {
    let mut imports = Vec::new();
    for branch in split_top_level(tree.trim()) {
        let branch = branch.trim();
        if branch.is_empty() {
            continue;
        }
        if let Some(open) = branch.find('{') {
            let mut nested = prefix.to_vec();
            nested.extend(path_segments(&branch[..open]));
            let inner = branch[open + 1..].trim_end().trim_end_matches('}');
            imports.extend(expand_use_tree(&nested, inner));
            continue;
        }
        let (target, rename) = branch
            .split_once(" as ")
            .map_or((branch, None), |(target, rename)| {
                (target, Some(rename.trim()))
            });
        let mut full = prefix.to_vec();
        full.extend(path_segments(target).filter(|segment| *segment != "self"));
        let bound = full.last().copied().filter(|last| *last != "*");
        let local_name = match rename {
            Some("_") => None,
            Some(rename) => Some(rename.to_owned()),
            None => bound.map(str::to_owned),
        };
        imports.push(Import {
            path: full.join("::"),
            local_name,
        });
    }
    imports
}

fn path_segments(path: &str) -> impl Iterator<Item = &str> {
    path.split("::")
        .map(str::trim)
        .filter(|segment| !segment.is_empty())
}

/// Splits `tree` at commas outside braces.
fn split_top_level(tree: &str) -> Vec<&str> {
    let mut branches = Vec::new();
    let mut depth = 0_u32;
    let mut start = 0;
    for (index, character) in tree.char_indices() {
        match character {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                branches.push(&tree[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    branches.push(&tree[start..]);
    branches
}

/// Paths written in code outside `use` declarations: identifiers joined by
/// `::`, not continuing a longer path.
fn inline_paths(code: &str) -> Vec<String> {
    let characters: Vec<char> = code.chars().collect();
    let mut paths = Vec::new();
    let mut index = 0;
    while index < characters.len() {
        let starts_identifier = (characters[index].is_alphabetic() || characters[index] == '_')
            && (index == 0 || !is_identifier_character(characters[index - 1]));
        let continues_path = index >= 3
            && characters[index - 1] == ':'
            && characters[index - 2] == ':'
            && (is_identifier_character(characters[index - 3]) || characters[index - 3] == '>');
        if !starts_identifier || continues_path {
            index += 1;
            continue;
        }
        let (path, end) = path_at(&characters, index);
        if path.contains("::") {
            paths.push(path);
        }
        index = end;
    }
    paths
}

/// The `::`-joined identifiers starting at `start`, and the offset after them.
fn path_at(characters: &[char], start: usize) -> (String, usize) {
    let mut path = String::new();
    let mut position = start;
    loop {
        let segment_end = (position..characters.len())
            .find(|offset| !is_identifier_character(characters[*offset]))
            .unwrap_or(characters.len());
        path.extend(&characters[position..segment_end]);
        let continues = characters.get(segment_end) == Some(&':')
            && characters.get(segment_end + 1) == Some(&':')
            && characters
                .get(segment_end + 2)
                .is_some_and(|next| next.is_alphabetic() || *next == '_');
        if !continues {
            return (path, segment_end);
        }
        path.push_str("::");
        position = segment_end + 2;
    }
}

fn is_identifier_character(character: char) -> bool {
    character.is_alphanumeric() || character == '_'
}

/// One production source file and its code without comments, literals, or
/// test items.
struct ProductionSource {
    /// Path relative to the workspace root.
    path: String,
    code: String,
}

/// The production sources of the member at `member_path`.
fn production_sources(root: &Path, member_path: &str) -> Result<Vec<ProductionSource>> {
    let member_directory = root.join(member_path);
    let mut files = Vec::new();
    collect_rust_sources(&member_directory.join("src"), &mut files)?;
    let build_script = member_directory.join("build.rs");
    if build_script.is_file() {
        files.push(build_script);
    }
    let mut test_only = BTreeSet::new();
    let mut sources = Vec::new();
    for file in files {
        let without_comments = mask(&fs::read_to_string(&file)?, Literals::Keep);
        if without_comments.contains("#![cfg(test)]") {
            test_only.insert(file.clone());
        }
        test_only.extend(test_module_paths(&file, &without_comments));
        sources.push((file, production_code(&without_comments)));
    }
    let mut production = Vec::new();
    for (file, code) in sources {
        if test_only
            .iter()
            .any(|test_path| file.starts_with(test_path))
        {
            continue;
        }
        production.push(ProductionSource {
            path: relative_path(root, &file)?,
            code,
        });
    }
    Ok(production)
}

/// Source code without comments, string and character literal contents, and
/// items compiled only under `cfg(test)`.
fn production_code(source: &str) -> String {
    strip_test_items(&mask(source, Literals::Blank))
}

/// Files and directories of modules `file` declares only under `cfg(test)`.
fn test_module_paths(file: &Path, code: &str) -> Vec<PathBuf> {
    let Some(directory) = file.parent() else {
        return Vec::new();
    };
    let owns_directory = file
        .file_name()
        .is_some_and(|name| name == "lib.rs" || name == "main.rs" || name == "mod.rs");
    let module_directory = if owns_directory {
        directory.to_path_buf()
    } else {
        file.with_extension("")
    };
    let mut paths = Vec::new();
    for (name, path_attribute) in test_module_declarations(code) {
        if let Some(path_attribute) = path_attribute {
            let declared = directory.join(path_attribute);
            paths.push(declared.with_extension(""));
            paths.push(declared);
        } else {
            paths.push(module_directory.join(format!("{name}.rs")));
            paths.push(module_directory.join(&name));
        }
    }
    paths
}

/// `mod name;` declarations under `cfg(test)`, with their `#[path]` value.
fn test_module_declarations(code: &str) -> Vec<(String, Option<String>)> {
    let mut declarations = Vec::new();
    let mut search_from = 0;
    while let Some((_, after)) = next_test_cfg(code, search_from) {
        search_from = after;
        if let Some((name, path_attribute, ';')) = module_after_attributes(&code[after..]) {
            declarations.push((name, path_attribute));
        }
    }
    declarations
}

/// Removes every item that follows a `cfg(test)` attribute.
fn strip_test_items(code: &str) -> String {
    let mut kept = String::new();
    let mut cursor = 0;
    while let Some((attribute_start, after)) = next_test_cfg(code, cursor) {
        kept.push_str(&code[cursor..attribute_start]);
        cursor = item_end(code, after);
    }
    kept.push_str(&code[cursor..]);
    kept
}

/// The offset after the item that starts at `start`: its first `;` or its
/// first brace block outside parentheses and brackets.
fn item_end(code: &str, start: usize) -> usize {
    let mut depth = 0_u32;
    for (offset, character) in code[start..].char_indices() {
        match character {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            ';' if depth == 0 => return start + offset + 1,
            '{' if depth == 0 => return matching_brace(code, start + offset),
            _ => {}
        }
    }
    code.len()
}

/// The next `cfg(test)` attribute, or `cfg(all(...))` with a `test` term, at
/// or after `from`, as its start and the offset just after it.
fn next_test_cfg(code: &str, from: usize) -> Option<(usize, usize)> {
    let mut search = from;
    loop {
        let start = search + code.get(search..)?.find("#[cfg(")?;
        let body_start = start + "#[cfg(".len();
        let end = body_start + code[body_start..].find(")]")? + ")]".len();
        let predicate: String = code[body_start..end - ")]".len()]
            .chars()
            .filter(|character| !character.is_whitespace())
            .collect();
        let all_terms = predicate
            .strip_prefix("all(")
            .and_then(|terms| terms.strip_suffix(')'));
        if predicate == "test"
            || all_terms.is_some_and(|terms| terms.split(',').any(|term| term == "test"))
        {
            return Some((start, end));
        }
        search = body_start;
    }
}

/// The module item that follows attributes, as its name, its `#[path]`
/// value, and whether it ends in `;` or opens a `{` block.
fn module_after_attributes(code: &str) -> Option<(String, Option<String>, char)> {
    let mut rest = code.trim_start();
    let mut path_attribute = None;
    while rest.starts_with("#[") {
        let end = rest.find(']')? + 1;
        if let Some(path) = rest[..end]
            .strip_prefix("#[path")
            .and_then(|tail| tail.split('"').nth(1))
        {
            path_attribute = Some(path.to_owned());
        }
        rest = rest[end..].trim_start();
    }
    if let Some(visible) = rest.strip_prefix("pub") {
        rest = visible.trim_start();
        if rest.starts_with('(') {
            rest = rest[rest.find(')')? + 1..].trim_start();
        }
    }
    let declaration = rest.strip_prefix("mod ")?.trim_start();
    let name_end = declaration.find(|character: char| !is_identifier_character(character))?;
    let ending = declaration[name_end..].trim_start().chars().next()?;
    Some((declaration[..name_end].to_owned(), path_attribute, ending))
}

/// The offset after the brace matching the one at `open`. Expects masked
/// code, with no braces inside literals.
fn matching_brace(code: &str, open: usize) -> usize {
    let mut depth = 0_u32;
    for (offset, character) in code[open..].char_indices() {
        match character {
            '{' => depth += 1,
            '}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return open + offset + 1;
                }
            }
            _ => {}
        }
    }
    code.len()
}

/// Whether [`mask`] keeps string literal contents.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Literals {
    Keep,
    Blank,
}

/// Removes comments, and with [`Literals::Blank`] also the contents of string
/// and character literals, leaving their quotes.
fn mask(source: &str, literals: Literals) -> String {
    let characters: Vec<char> = source.chars().collect();
    let mut masked = String::with_capacity(source.len());
    let mut index = 0;
    while index < characters.len() {
        let next = characters.get(index + 1).copied();
        let end = match (characters[index], next) {
            ('/', Some('/')) => line_comment_end(&characters, index),
            ('/', Some('*')) => block_comment_end(&characters, index),
            ('"', _) => string_end(&characters, index),
            ('\'', _) => character_literal_end(&characters, index),
            _ => {
                masked.push(characters[index]);
                index += 1;
                continue;
            }
        };
        match characters[index] {
            '"' | '\'' if literals == Literals::Keep || end == index + 1 => {
                masked.extend(&characters[index..end]);
            }
            '"' => masked.push_str("\"\""),
            '\'' => masked.push_str("' '"),
            _ => masked.push(' '),
        }
        index = end;
    }
    masked
}

fn line_comment_end(characters: &[char], start: usize) -> usize {
    (start..characters.len())
        .find(|offset| characters[*offset] == '\n')
        .unwrap_or(characters.len())
}

/// The offset after the block comment opened at `start`, honoring nesting.
fn block_comment_end(characters: &[char], start: usize) -> usize {
    let mut depth = 0_u32;
    let mut index = start;
    while index + 1 < characters.len() {
        match (characters[index], characters[index + 1]) {
            ('/', '*') => {
                depth += 1;
                index += 2;
            }
            ('*', '/') => {
                depth = depth.saturating_sub(1);
                index += 2;
                if depth == 0 {
                    return index;
                }
            }
            _ => index += 1,
        }
    }
    characters.len()
}

/// The offset after the string literal whose opening quote is at `open`,
/// including raw strings such as `r#"..."#`.
fn string_end(characters: &[char], open: usize) -> usize {
    let hashes = characters[..open]
        .iter()
        .rev()
        .take_while(|character| **character == '#')
        .count();
    let raw = open > hashes
        && characters[open - hashes - 1] == 'r'
        && (open == hashes + 1
            || !is_identifier_character(characters[open - hashes - 2])
            || characters[open - hashes - 2] == 'b');
    let closing_hashes = if raw { hashes } else { 0 };
    let mut index = open + 1;
    while index < characters.len() {
        if !raw && characters[index] == '\\' {
            index += 2;
            continue;
        }
        let closes = characters[index] == '"'
            && characters[index + 1..]
                .iter()
                .take(closing_hashes)
                .filter(|character| **character == '#')
                .count()
                == closing_hashes;
        if closes {
            return index + 1 + closing_hashes;
        }
        index += 1;
    }
    characters.len()
}

/// The offset after the character literal at `open`, or after the quote of a
/// lifetime or label.
fn character_literal_end(characters: &[char], open: usize) -> usize {
    if characters.get(open + 1) == Some(&'\\') {
        return (open + 3..characters.len())
            .find(|offset| characters[*offset] == '\'')
            .map_or(characters.len(), |close| close + 1);
    }
    if characters.get(open + 2) == Some(&'\'') {
        open + 3
    } else {
        open + 1
    }
}

fn workspace_root() -> Result<PathBuf> {
    let manifest_directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_directory
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .ok_or_else(|| eyre!("CARGO_MANIFEST_DIR has no grandparent: {manifest_directory:?}"))
}

fn relative_path(root: &Path, path: &Path) -> Result<String> {
    Ok(path
        .strip_prefix(root)?
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/"))
}

fn collect_rust_sources(directory: &Path, paths: &mut Vec<PathBuf>) -> Result<()> {
    if !directory.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            collect_rust_sources(&path, paths)?;
        } else if file_type.is_file() && path.extension().is_some_and(|extension| extension == "rs")
        {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(())
}

//! `zinder_source::decode` is the decoder of record.
//!
//! Indexer admission stays in this module. The portable wallet verifier
//! can read only a v4 transaction whose bytes already match a proven ID.
//! All other references to parsing libraries must list their purpose.
//!
//! Production code is each workspace member's `src/` tree and `build.rs`, less
//! the items compiled only under `cfg(test)`. Tests, examples, and benches may
//! decode, for example to cross-check the decoder against Zebra.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use eyre::{Result, ensure, eyre};
use toml::Table;

/// The only module that decodes raw blocks and admits transactions.
const DECODE_MODULE: &[&str] = &[
    "crates/zinder-source/src/decode.rs",
    "crates/zinder-source/src/decode/",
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
/// parts.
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
        source: "crates/zinder-core/src/commitment_tree_frontier.rs",
        package: "zcash_primitives",
        items: &[
            "merkle_tree::HashSer",
            "merkle_tree::read_commitment_tree",
            "merkle_tree::write_commitment_tree",
        ],
        reason: "wallets verify canonical commitment-tree encodings against proven roots",
    },
    AllowedItems {
        source: "crates/zinder-core/src/commitment_tree_frontier.rs",
        package: "orchard",
        items: &["tree::MerkleHashOrchard"],
        reason: "Orchard and Ironwood frontier roots",
    },
    AllowedItems {
        source: "crates/zinder-core/src/commitment_tree_frontier.rs",
        package: "sapling-crypto",
        items: &["Node"],
        reason: "Sapling frontier roots",
    },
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
        source: "crates/zinder-testkit/src/construction_fixture.rs",
        package: "zebra-chain",
        items: &["serialization::ZcashSerialize"],
        reason: "builds synthetic test blocks",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/construction_fixture.rs",
        package: "zcash_primitives",
        items: &["transaction::Authorized", "transaction::TxVersion"],
        reason: "strips transparent inputs from captured test transactions",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/construction_fixture.rs",
        package: "zcash_transparent",
        items: &["bundle::Bundle"],
        reason: "strips transparent inputs from captured test transactions",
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

/// A wallet checks the disclosed bytes of a v4 transaction after Merkle
/// verification. The SDK cannot depend on the indexer's node adapter.
const WALLET_PREIMAGE: &str = "crates/zinder-core/src/history/verification/scan/legacy.rs";
const LEGACY_BYTES: &str = "transaction::bytes::TransactionBytes";
const LEGACY_READ: &str = "transaction::bytes::TransactionBytes::read";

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
        source: "crates/zinder-testkit/src/construction_fixture.rs",
        package: "zebra-chain",
        items: &[
            "block::Block",
            "serialization::ZcashDeserialize",
            "serialization::ZcashDeserializeInto",
            "transaction::Transaction",
        ],
        reason: "builds synthetic test blocks; zinder-testkit is only a dev-dependency",
    },
    AllowedItems {
        source: "crates/zinder-testkit/src/construction_fixture.rs",
        package: "zcash_primitives",
        items: &["transaction::Transaction", "transaction::TransactionData"],
        reason: "rebuilds captured test transactions; zinder-testkit is only a dev-dependency",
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
        named.contains(&(
            WALLET_PREIMAGE.into(),
            "zcash_primitives",
            LEGACY_READ.into()
        )),
        "remove the stale wallet v4 preimage allowance"
    );
    ensure!(
        offenders.is_empty(),
        "unexpected consensus decoder outside `zinder_source::decode`:\n  {}\n\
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
        DECODE_EXCEPTIONS
            .iter()
            .all(|exception| workspace.member_of(exception.source).is_some()),
        "every decode exception must name a source in a workspace member"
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
    "#
    .parse()?;

    let found: BTreeSet<(String, String, bool)> = dependencies(&manifest, workspace_dependencies)
        .into_iter()
        .filter_map(|dependency| {
            let parsing = parsing_package(&dependency.package)?;
            Some((
                dependency.package.clone(),
                dependency.crate_name(parsing),
                dependency.production,
            ))
        })
        .collect();
    let expected: BTreeSet<(String, String, bool)> = [
        ("zebra-chain", "zebra_chain", true),
        ("zebra-chain", "chain", true),
        ("zcash_primitives", "zcash_primitives", true),
        ("sapling-crypto", "sapling", true),
        ("orchard", "orchard", false),
    ]
    .into_iter()
    .map(|(package, crate_name, production)| {
        (package.to_owned(), crate_name.to_owned(), production)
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

#[test]
fn wallet_preimage_check_only_permits_the_byte_reader() {
    let package = "zcash_primitives";
    assert!(path_problem(WALLET_PREIMAGE, package, LEGACY_READ).is_none());
    for name in [
        "transaction::Transaction::read",
        "transaction::bytes::TransactionBytes::write",
        "block::BlockHeader::read",
    ] {
        assert!(path_problem(WALLET_PREIMAGE, package, name).is_some());
    }
    assert!(path_problem("crates/zinder-core/src/history.rs", package, LEGACY_READ).is_some());
    assert!(path_problem(WALLET_PREIMAGE, "zebra-chain", LEGACY_READ).is_some());
}

/// Returns why `path`, named from `package` in `source`, breaks the
/// containment, or `None` when it is allowed.
fn path_problem(source: &str, package: &str, path: &str) -> Option<String> {
    if source == WALLET_PREIMAGE
        && package == "zcash_primitives"
        && matches!(path, LEGACY_BYTES | LEGACY_READ)
    {
        return None;
    }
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
                    production,
                });
            }
        }
    }
    found
}

/// The package a dependency entry resolves to.
fn dependency_package(
    key: &str,
    specification: &toml::Value,
    workspace_dependencies: &Table,
) -> String {
    let inherits = specification
        .get("workspace")
        .and_then(toml::Value::as_bool)
        .unwrap_or(false);
    let declaration = if inherits {
        workspace_dependencies.get(key)
    } else {
        Some(specification)
    };
    declaration
        .and_then(|declaration| declaration.get("package"))
        .and_then(toml::Value::as_str)
        .unwrap_or(key)
        .to_owned()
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

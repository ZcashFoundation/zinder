//! Defective headers keep the fields they name.
//!
//! A header whose frame is intact keeps the identity and network it names
//! beside any defect, and admission refuses a foreign one as foreign in
//! either generation, before any other fact. A broken frame names nothing.

use super::*;

const FOREIGN_NETWORK: Network = Network::ZcashTestnet;
const UNKNOWN_NETWORK_ID: u32 = u32::MAX;
const UNKNOWN_NETWORK_NAME: &str = "testnet";

/// Encodes the frozen frame around arbitrary field values.
fn framed(identity: &str, network_id: u32, store: u16, floor: u16) -> Vec<u8> {
    let mut encoded = STORE_HEADER_MAGIC.to_vec();
    encoded.push(u8::try_from(identity.len()).unwrap_or(u8::MAX));
    encoded.extend_from_slice(identity.as_bytes());
    encoded.extend_from_slice(&network_id.to_be_bytes());
    encoded.extend_from_slice(&store.to_be_bytes());
    encoded.extend_from_slice(&floor.to_be_bytes());
    encoded
}

/// One defective header's fields, readable from both engines.
#[derive(Clone, Copy)]
struct Fields {
    identity: &'static str,
    network: Option<Network>,
    store: u16,
    floor: u16,
}

impl Fields {
    fn encoded(self) -> Vec<u8> {
        let network_id = self.network.map_or(UNKNOWN_NETWORK_ID, Network::id);
        framed(self.identity, network_id, self.store, self.floor)
    }

    fn row(self) -> StoreContents {
        let network = self.network.map_or(UNKNOWN_NETWORK_NAME, |network| {
            zinder_core::wire::encode_zinder_native_chain_name(network)
        });
        StoreContents::from_postgres_header_row(
            self.identity,
            network,
            i32::from(self.store),
            i32::from(self.floor),
        )
    }

    /// Both engines' observations, each with the defect its validating
    /// decoder reports.
    fn observed(self) -> TestResult<[(StoreContents, HeaderDefect); 2]> {
        let encoded = self.encoded();
        let network = self.network.map_or(UNKNOWN_NETWORK_NAME, |network| {
            zinder_core::wire::encode_zinder_native_chain_name(network)
        });
        let rocksdb = StoreHeader::decode(&encoded)
            .err()
            .ok_or("decoded a valid header")?;
        let postgres = StoreHeader::from_postgres_row(
            self.identity,
            network,
            i32::from(self.store),
            i32::from(self.floor),
        )
        .err()
        .ok_or("read a valid row")?;
        Ok([
            (StoreContents::from_encoded_header(&encoded), rocksdb),
            (self.row(), postgres),
        ])
    }
}

/// A defective header for `expected`'s store, and the refusal its
/// recognized fields earn: a mismatch when they name another lineage or
/// network, and `None` for a control that names nothing foreign.
fn defective_cases(expected: StoreIdentity) -> Vec<(Fields, Option<RefusalReason>)> {
    let own = expected.as_str();
    let other = match expected {
        StoreIdentity::Wallet => StoreIdentity::MaterializedViews,
        StoreIdentity::Canonical | StoreIdentity::MaterializedViews => StoreIdentity::Wallet,
    };
    let fields = |identity, network, store, floor| Fields {
        identity,
        network,
        store,
        floor,
    };
    let network_mismatch = Some(RefusalReason::ChainEpochNetworkMismatch {
        found: FOREIGN_NETWORK,
    });
    let identity_mismatch = Some(RefusalReason::StoreIdentityMismatch { found: other });
    let foreign = Some(FOREIGN_NETWORK);
    let unknown = None;
    vec![
        (fields(own, foreign, 0, 1), network_mismatch.clone()),
        (fields(own, foreign, 2, 0), network_mismatch.clone()),
        (fields(own, foreign, 1, 2), network_mismatch.clone()),
        (fields("zinder-v0", foreign, 1, 1), network_mismatch.clone()),
        (fields("", foreign, 1, 1), network_mismatch),
        (
            fields(other.as_str(), unknown, 1, 1),
            identity_mismatch.clone(),
        ),
        (
            fields(other.as_str(), Some(NETWORK), 0, 1),
            identity_mismatch,
        ),
        (fields(own, Some(NETWORK), 0, 1), None),
        (fields(own, Some(NETWORK), 2, 0), None),
        (fields(own, Some(NETWORK), 1, 2), None),
        (fields(own, unknown, 1, 1), None),
        (fields("zinder-v0", Some(NETWORK), 1, 1), None),
        (fields("zinder-v0", unknown, 1, 1), None),
        (fields("", Some(NETWORK), 1, 1), None),
    ]
}

/// A broken frame around foreign fields: nothing is recognized from it.
fn broken_foreign_frames(expected: StoreIdentity) -> TestResult<Vec<StoreContents>> {
    let foreign = StoreHeader::new(expected, FOREIGN_NETWORK, schema(1), schema(1))
        .ok_or("foreign header")?
        .encode();
    let mut trailing = foreign.clone();
    trailing.push(0);
    let truncated = foreign.get(..foreign.len() - 1).ok_or("truncate")?;
    let unmagic = foreign.get(1..).ok_or("strip")?;
    Ok([truncated, &trailing[..], unmagic]
        .into_iter()
        .map(StoreContents::from_encoded_header)
        .collect())
}

#[test]
fn decoders_keep_the_fields_a_defective_header_names() -> TestResult {
    for identity in [
        StoreIdentity::Canonical,
        StoreIdentity::Wallet,
        StoreIdentity::MaterializedViews,
    ] {
        for (fields, _) in defective_cases(identity) {
            for (contents, defect) in fields.observed()? {
                let StoreContents::DefectiveHeader(defective) = contents else {
                    return Err(format!("{contents:?} is not a defective header"));
                };
                assert_eq!(defective.defect(), defect, "{contents:?}");
                let named = [
                    StoreIdentity::Canonical,
                    StoreIdentity::Wallet,
                    StoreIdentity::MaterializedViews,
                ]
                .into_iter()
                .find(|known| known.as_str() == fields.identity);
                assert_eq!(defective.identity(), named, "{contents:?}");
                assert_eq!(defective.network(), fields.network, "{contents:?}");
            }
        }
        for contents in broken_foreign_frames(identity)? {
            assert!(
                matches!(
                    contents,
                    StoreContents::InvalidHeader {
                        defect: HeaderDefect::MissingMagic | HeaderDefect::Length { .. }
                    }
                ),
                "a broken frame names nothing: {contents:?}"
            );
        }
        let valid = header(identity, 2, 1)?;
        assert_eq!(
            StoreContents::from_encoded_header(&valid.encode()),
            StoreContents::Header(valid)
        );
        assert_eq!(
            StoreContents::from_postgres_header_row(identity.as_str(), "zcash-regtest", 2, 1),
            StoreContents::Header(valid)
        );
    }
    Ok(())
}

#[test]
fn defective_headers_report_their_recognized_fields() -> TestResult {
    let context = derived_context(StoreEngine::Postgres, StoreIdentity::Wallet, 1, 1)?;
    let defective = context.assess(StoreObservation::new(
        StoreContents::from_postgres_header_row("wallet", "zcash-testnet", 0, 1),
    ));
    let document = json(&defective)?;
    assert!(
        document.contains(concat!(
            r#""store":{"state":"invalid_header","defect":{"kind":"invalid_schema","schema":0},"#,
            r#""identity":"wallet","network":"zcash-testnet"}"#
        )),
        "{document}"
    );
    let unnamed = context.assess(StoreObservation::new(
        StoreContents::from_postgres_header_row("", "regtest", 1, 1),
    ));
    let document = json(&unnamed)?;
    assert!(
        document.contains(concat!(
            r#""store":{"state":"invalid_header","defect":{"kind":"missing_identity"},"#,
            r#""identity":null,"network":null}"#
        )),
        "{document}"
    );
    let broken = context.assess(StoreObservation::new(StoreContents::from_encoded_header(
        b"ZNDRSTHD",
    )));
    let document = json(&broken)?;
    assert!(
        document
            .contains(r#""store":{"state":"invalid_header","defect":{"kind":"length","found":8}}"#),
        "{document}"
    );
    Ok(())
}

/// What every role does with an assessment: refuse with `refusal`, or open
/// the active generation when `refusal` is `None`.
fn assert_every_role(label: &str, assessment: &SchemaAssessment, refusal: Option<&RefusalReason>) {
    if let Some(reason) = refusal {
        assert_eq!(
            assessment.decision(),
            &AdmissionDecision::Refused(reason.clone()),
            "{label}"
        );
        assert_refused_everywhere(assessment, reason.code(), reason.remedy());
    } else {
        for role in SERVING_ROLES {
            assert!(
                matches!(assessment.disposition(role), Disposition::Open(_)),
                "{label}: {role:?} {:?}",
                assessment.decision()
            );
        }
    }
}

#[test]
fn a_defective_active_header_is_refused_as_foreign_first() -> TestResult {
    for engine in ENGINES {
        for identity in [
            StoreIdentity::Canonical,
            StoreIdentity::Wallet,
            StoreIdentity::MaterializedViews,
        ] {
            let binary = support(engine, identity, 2, 2, Vec::new())?;
            let staged = unfinished(header(identity, 2, 2)?);
            let mut cases = Vec::new();
            for (fields, foreign) in defective_cases(identity) {
                for (contents, defect) in fields.observed()? {
                    let refusal = foreign.clone().unwrap_or(RefusalReason::RebuildRequired {
                        cause: RebuildCause::InvalidHeader { defect },
                    });
                    cases.push((contents, refusal));
                }
            }
            for contents in broken_foreign_frames(identity)? {
                let StoreContents::InvalidHeader { defect } = contents else {
                    return Err(format!("{contents:?} is not invalid"));
                };
                let cause = RebuildCause::InvalidHeader { defect };
                cases.push((contents, RefusalReason::RebuildRequired { cause }));
            }
            for (contents, refusal) in cases {
                let mut observations = vec![
                    StoreObservation::new(contents),
                    StoreObservation::new(contents).with_rebuild(RebuildState::Unfinished),
                ];
                if identity != StoreIdentity::Canonical {
                    observations
                        .push(StoreObservation::new(contents).with_staged_generation(staged));
                }
                for observation in observations {
                    for context in engine_contexts(&binary, engine) {
                        let label = format!("{engine:?} {identity:?} active {contents:?}");
                        assert_every_role(&label, &context.assess(observation), Some(&refusal));
                    }
                }
            }
        }
    }
    Ok(())
}

/// The shapes a staged generation sits in: beside a READY active
/// generation that serves the binary, and beside an unfinished one, where
/// the stage decides.
fn staged_shapes(identity: StoreIdentity) -> TestResult<[(u16, GenerationObservation); 2]> {
    let active = header(identity, 1, 1)?;
    Ok([
        (1, GenerationObservation::new(StoreContents::Header(active))),
        (2, unfinished(active)),
    ])
}

#[test]
fn a_defective_staged_header_is_refused_as_foreign_first() -> TestResult {
    for engine in ENGINES {
        for identity in DERIVED {
            let mut cases = Vec::new();
            for (fields, foreign) in defective_cases(identity) {
                for (contents, defect) in fields.observed()? {
                    cases.push((contents, defect, foreign.clone()));
                }
            }
            for contents in broken_foreign_frames(identity)? {
                let StoreContents::InvalidHeader { defect } = contents else {
                    return Err(format!("{contents:?} is not invalid"));
                };
                cases.push((contents, defect, None));
            }
            for (binary, active) in staged_shapes(identity)? {
                let support = support(engine, identity, binary, binary, Vec::new())?;
                let serving = active.rebuild() == RebuildState::Absent;
                for (contents, defect, foreign) in &cases {
                    let cause = RebuildCause::InvalidHeader { defect: *defect };
                    let refusal = foreign.clone().or_else(|| {
                        (!serving).then_some(RefusalReason::StagedGenerationUnusable { cause })
                    });
                    for rebuild in [RebuildState::Unfinished, RebuildState::Absent] {
                        let staged = GenerationObservation::new(*contents).with_rebuild(rebuild);
                        let observation =
                            StoreObservation::from(active).with_staged_generation(staged);
                        for context in engine_contexts(&support, engine) {
                            let label =
                                format!("{engine:?} {identity:?} B={binary} staged {contents:?}");
                            let assessment = context.assess(observation);
                            assert_every_role(&label, &assessment, refusal.as_ref());
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

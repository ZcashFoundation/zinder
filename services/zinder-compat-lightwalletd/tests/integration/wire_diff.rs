//! The differential parity suite's field naming: each comparison must name
//! the first differing field, so a failure points at one wire field instead
//! of two whole replies.

use eyre::{Result, eyre};
use tonic::Code;
use zinder_proto::compat::lightwalletd::{
    CompactBlock, CompactTx, GetAddressUtxosReply, PqOutputData,
};

use crate::common::wire_diff::{
    CaseVerdict, FieldDifference, Observed, StreamEnd, first_difference, judge,
};

fn transaction(index: u64, fee: u32) -> CompactTx {
    CompactTx {
        index,
        txid: vec![u8::try_from(index).unwrap_or(u8::MAX); 2],
        fee,
        ..CompactTx::default()
    }
}

fn block(height: u64, vtx: Vec<CompactTx>) -> CompactBlock {
    CompactBlock {
        height,
        vtx,
        ..CompactBlock::default()
    }
}

fn expect_difference<T: std::fmt::Debug>(
    zinder: &Observed<T>,
    reference: &Observed<T>,
) -> Result<FieldDifference> {
    first_difference(zinder, reference).ok_or_else(|| eyre!("expected a difference"))
}

#[test]
fn identical_observations_have_no_difference() {
    let observed = || Observed::Stream {
        messages: vec![block(1, vec![transaction(0, 10)])],
        end: StreamEnd::Completed,
    };
    assert_eq!(first_difference(&observed(), &observed()), None);
}

#[test]
fn names_a_nested_scalar_field_with_list_indices() -> Result<()> {
    let zinder = Observed::Stream {
        messages: vec![
            block(1, vec![transaction(0, 10)]),
            block(2, vec![transaction(0, 10), transaction(1, 20)]),
        ],
        end: StreamEnd::Completed,
    };
    let reference = Observed::Stream {
        messages: vec![
            block(1, vec![transaction(0, 10)]),
            block(2, vec![transaction(0, 10), transaction(1, 21)]),
        ],
        end: StreamEnd::Completed,
    };
    let difference = expect_difference(&zinder, &reference)?;
    assert_eq!(difference.path, "Stream.messages[1].vtx[1].fee");
    assert_eq!(difference.zinder, "20");
    assert_eq!(difference.reference, "21");
    Ok(())
}

#[test]
fn names_the_missing_element_when_one_stream_is_shorter() -> Result<()> {
    let zinder = Observed::Stream {
        messages: vec![block(1, Vec::new())],
        end: StreamEnd::Completed,
    };
    let reference = Observed::Stream {
        messages: vec![block(1, Vec::new()), block(2, Vec::new())],
        end: StreamEnd::Completed,
    };
    let difference = expect_difference(&zinder, &reference)?;
    assert_eq!(difference.path, "Stream.messages[1]");
    assert_eq!(difference.zinder, "<absent>");
    assert!(difference.reference.starts_with("CompactBlock {"));
    Ok(())
}

#[test]
fn reports_message_order_as_the_first_differing_field() -> Result<()> {
    let zinder = Observed::Stream {
        messages: vec![block(2, Vec::new()), block(1, Vec::new())],
        end: StreamEnd::Completed,
    };
    let reference = Observed::Stream {
        messages: vec![block(1, Vec::new()), block(2, Vec::new())],
        end: StreamEnd::Completed,
    };
    let difference = expect_difference(&zinder, &reference)?;
    assert_eq!(difference.path, "Stream.messages[0].height");
    Ok(())
}

#[test]
fn names_stream_termination_differences() -> Result<()> {
    let zinder: Observed<CompactBlock> = Observed::Stream {
        messages: Vec::new(),
        end: StreamEnd::Failed(Code::OutOfRange),
    };
    let reference: Observed<CompactBlock> = Observed::Stream {
        messages: Vec::new(),
        end: StreamEnd::Completed,
    };
    let difference = expect_difference(&zinder, &reference)?;
    assert_eq!(difference.path, "Stream.end");
    assert_eq!(difference.zinder, "Failed(OutOfRange)");
    assert_eq!(difference.reference, "Completed");
    Ok(())
}

#[test]
fn names_status_code_differences() -> Result<()> {
    let zinder: Observed<CompactBlock> = Observed::Status(Code::NotFound);
    let reference: Observed<CompactBlock> = Observed::Status(Code::InvalidArgument);
    let difference = expect_difference(&zinder, &reference)?;
    assert_eq!(difference.path, "Status");
    assert_eq!(difference.zinder, "NotFound");
    assert_eq!(difference.reference, "InvalidArgument");
    Ok(())
}

#[test]
fn shows_both_outcomes_when_one_side_fails_and_the_other_replies() -> Result<()> {
    let zinder = Observed::Reply(block(1, Vec::new()));
    let reference: Observed<CompactBlock> = Observed::Status(Code::NotFound);
    let difference = expect_difference(&zinder, &reference)?;
    assert_eq!(difference.path, "");
    assert!(difference.zinder.starts_with("Reply("));
    assert_eq!(difference.reference, "Status(NotFound)");
    Ok(())
}

#[test]
fn names_optional_message_presence() -> Result<()> {
    let legacy = GetAddressUtxosReply {
        address: "t".to_owned(),
        ..GetAddressUtxosReply::default()
    };
    let post_quantum = GetAddressUtxosReply {
        pq: Some(PqOutputData::default()),
        ..legacy.clone()
    };
    let difference = expect_difference(&Observed::Reply(legacy), &Observed::Reply(post_quantum))?;
    assert_eq!(difference.path, "Reply.pq");
    assert_eq!(difference.zinder, "None");
    Ok(())
}

fn differing(case: &str) -> (String, Option<FieldDifference>) {
    (
        case.to_owned(),
        Some(FieldDifference {
            path: "Status".to_owned(),
            zinder: "InvalidArgument".to_owned(),
            reference: "Unknown".to_owned(),
        }),
    )
}

fn matching(case: &str) -> (String, Option<FieldDifference>) {
    (case.to_owned(), None)
}

#[test]
fn an_expected_difference_that_still_differs_passes() {
    let judgement = judge(
        vec![matching("height 1"), differing("malformed bad checksum")],
        &["bad checksum"],
    );
    assert!(judgement.passes());
    assert!(matches!(
        judgement.verdicts[1].1,
        CaseVerdict::Expected(0, _)
    ));
}

#[test]
fn an_unexpected_difference_fails() {
    let judgement = judge(vec![differing("height 1")], &[]);
    assert!(!judgement.passes());
    assert!(matches!(judgement.verdicts[0].1, CaseVerdict::Differs(_)));
}

#[test]
fn an_expected_difference_whose_cases_all_match_is_stale() {
    let judgement = judge(
        vec![
            matching("every pool"),
            matching("heights 1 to 4 with every pool"),
        ],
        &["every pool"],
    );
    assert_eq!(judgement.stale, vec![0]);
    assert_eq!(judgement.unmatched, Vec::<usize>::new());
    assert!(!judgement.passes());
}

#[test]
fn an_expected_difference_that_covers_no_case_is_unmatched() {
    let judgement = judge(
        vec![differing("malformed bad checksum")],
        &["malformed bad checksum", "malformed bad chekcsum"],
    );
    assert_eq!(judgement.unmatched, vec![1]);
    assert_eq!(judgement.stale, Vec::<usize>::new());
    assert!(!judgement.passes());
}

#[test]
fn names_fields_of_a_named_projection() -> Result<()> {
    #[derive(Debug)]
    #[allow(
        dead_code,
        reason = "first_difference reads the fields through their Debug rendering"
    )]
    struct Capabilities {
        pq_transparent_support: bool,
        pq_compact_support: bool,
    }
    let difference = expect_difference(
        &Observed::Reply(Capabilities {
            pq_transparent_support: true,
            pq_compact_support: false,
        }),
        &Observed::Reply(Capabilities {
            pq_transparent_support: true,
            pq_compact_support: true,
        }),
    )?;
    assert_eq!(difference.path, "Reply.pq_compact_support");
    Ok(())
}

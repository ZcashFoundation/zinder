//! The differential parity suite's comparison.
//!
//! Each comparison must name the differing fields, so a failure points at
//! wire fields instead of two whole replies; a known divergence accepts only
//! the differences it lists; and a call that times out never passes.

use std::{future::Future, time::Duration};

use eyre::{Result, eyre};
use futures_util::{Stream, StreamExt as _, stream};
use tonic::{Code, Response, Status};
use zinder_proto::compat::lightwalletd::{
    CompactBlock, CompactTx, GetAddressUtxosReply, PqOutputData,
};

use crate::common::wire_diff::{
    CaseOutcome, CaseVerdict, Expectation, ExpectedDifference, FieldDifference, Observed,
    StreamEnd, differences, first_difference, judge, observe_stream_within,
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

const BAD_CHECKSUM: &[ExpectedDifference] = &[ExpectedDifference {
    path: "Status",
    zinder: "InvalidArgument",
    reference: "Unknown",
}];

fn status_difference(zinder: &str, reference: &str) -> FieldDifference {
    FieldDifference {
        path: "Status".to_owned(),
        zinder: zinder.to_owned(),
        reference: reference.to_owned(),
    }
}

fn differing(case: &str, differences: Vec<FieldDifference>) -> (String, CaseOutcome) {
    (
        case.to_owned(),
        CaseOutcome {
            differences,
            timed_out: false,
        },
    )
}

fn matching(case: &str) -> (String, CaseOutcome) {
    (case.to_owned(), CaseOutcome::default())
}

const fn expectation<'a>(
    case_contains: &'a str,
    differences: &'a [ExpectedDifference],
) -> Expectation<'a> {
    Expectation {
        case_contains,
        differences,
    }
}

#[test]
fn an_expected_difference_that_still_differs_passes() {
    let judgement = judge(
        vec![
            matching("height 1"),
            differing(
                "malformed bad checksum",
                vec![status_difference("InvalidArgument", "Unknown")],
            ),
        ],
        &[expectation("bad checksum", BAD_CHECKSUM)],
    );
    assert!(judgement.passes());
    assert!(matches!(
        judgement.verdicts[1].1,
        CaseVerdict::Expected(0, _)
    ));
}

#[test]
fn an_unexpected_difference_fails() {
    let judgement = judge(
        vec![differing(
            "height 1",
            vec![status_difference("InvalidArgument", "Unknown")],
        )],
        &[],
    );
    assert!(!judgement.passes());
    assert!(matches!(judgement.verdicts[0].1, CaseVerdict::Differs(_)));
}

#[test]
fn a_covered_case_with_a_different_status_code_fails() {
    let judgement = judge(
        vec![differing(
            "malformed bad checksum",
            vec![status_difference("Internal", "Unknown")],
        )],
        &[expectation("bad checksum", BAD_CHECKSUM)],
    );
    assert!(!judgement.passes());
    assert_eq!(
        judgement.verdicts[0].1,
        CaseVerdict::Differs(status_difference("Internal", "Unknown"))
    );
}

#[test]
fn a_covered_case_with_an_extra_differing_field_fails() {
    let unrelated = FieldDifference {
        path: "Stream.messages[0].vtx[0].fee".to_owned(),
        zinder: "20".to_owned(),
        reference: "21".to_owned(),
    };
    let judgement = judge(
        vec![differing(
            "malformed bad checksum",
            vec![
                status_difference("InvalidArgument", "Unknown"),
                unrelated.clone(),
            ],
        )],
        &[expectation("bad checksum", BAD_CHECKSUM)],
    );
    assert!(!judgement.passes());
    assert_eq!(judgement.verdicts[0].1, CaseVerdict::Differs(unrelated));
}

#[test]
fn an_expected_difference_whose_cases_all_match_is_stale() {
    let judgement = judge(
        vec![
            matching("every pool"),
            matching("heights 1 to 4 with every pool"),
        ],
        &[expectation("every pool", BAD_CHECKSUM)],
    );
    assert_eq!(judgement.stale, vec![0]);
    assert_eq!(judgement.unmatched, Vec::<usize>::new());
    assert!(!judgement.passes());
}

#[test]
fn an_expected_difference_that_covers_no_case_is_unmatched() {
    let judgement = judge(
        vec![differing(
            "malformed bad checksum",
            vec![status_difference("InvalidArgument", "Unknown")],
        )],
        &[
            expectation("malformed bad checksum", BAD_CHECKSUM),
            expectation("malformed bad chekcsum", BAD_CHECKSUM),
        ],
    );
    assert_eq!(judgement.unmatched, vec![1]);
    assert_eq!(judgement.stale, Vec::<usize>::new());
    assert!(!judgement.passes());
}

#[test]
fn every_difference_is_named_and_a_differing_subtree_is_one_difference() {
    let zinder = Observed::Stream {
        messages: vec![
            block(1, vec![transaction(0, 10)]),
            block(2, vec![transaction(0, 11)]),
        ],
        end: StreamEnd::Failed(Code::Unimplemented),
    };
    let reference = Observed::Stream {
        messages: vec![block(1, Vec::new()), block(2, vec![transaction(0, 12)])],
        end: StreamEnd::Completed,
    };
    let paths: Vec<String> = differences(&zinder, &reference)
        .into_iter()
        .map(|difference| difference.path)
        .collect();
    assert_eq!(
        paths,
        [
            "Stream.messages[0].vtx",
            "Stream.messages[1].vtx[0].fee",
            "Stream.end"
        ]
    );
}

fn stalling_stream(
    prefix: Vec<CompactBlock>,
) -> impl Future<
    Output = Result<Response<impl Stream<Item = Result<CompactBlock, Status>> + Unpin>, Status>,
> {
    let delivered = stream::iter(prefix.into_iter().map(Ok)).chain(stream::pending());
    std::future::ready(Ok(Response::new(delivered)))
}

#[tokio::test]
async fn a_stream_that_stalls_keeps_its_prefix_and_ends_timed_out() -> Result<()> {
    let observed = observe_stream_within(
        Duration::from_millis(50),
        stalling_stream(vec![block(1, Vec::new())]),
    )
    .await;
    let Observed::Stream { messages, end } = &observed else {
        return Err(eyre!("expected a stream observation, got {observed:?}"));
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(*end, StreamEnd::TimedOut);
    assert!(observed.timed_out());
    Ok(())
}

#[tokio::test]
async fn different_prefixes_followed_by_stalls_fail_even_when_covered() -> Result<()> {
    let (zinder, reference) = tokio::join!(
        observe_stream_within(
            Duration::from_millis(50),
            stalling_stream(vec![block(1, Vec::new())])
        ),
        observe_stream_within(
            Duration::from_millis(50),
            stalling_stream(vec![block(2, Vec::new())])
        ),
    );
    let outcome = CaseOutcome::of(&zinder, &reference);
    assert!(outcome.timed_out);
    let first = outcome
        .differences
        .first()
        .ok_or_else(|| eyre!("the retained prefixes must differ"))?;
    assert_eq!(first.path, "Stream.messages[0].height");
    let judgement = judge(
        vec![("range ending past the tip".to_owned(), outcome)],
        &[expectation(
            "range ending past the tip",
            &[ExpectedDifference {
                path: "Stream.messages[0].height",
                zinder: "",
                reference: "",
            }],
        )],
    );
    assert!(!judgement.passes());
    assert!(matches!(
        judgement.verdicts[0].1,
        CaseVerdict::TimedOut(Some(_))
    ));
    Ok(())
}

#[tokio::test]
async fn identical_stalled_streams_still_fail() {
    let (zinder, reference) = tokio::join!(
        observe_stream_within(Duration::from_millis(50), stalling_stream(Vec::new())),
        observe_stream_within(Duration::from_millis(50), stalling_stream(Vec::new())),
    );
    let judgement = judge(
        vec![(
            "default pools".to_owned(),
            CaseOutcome::of(&zinder, &reference),
        )],
        &[],
    );
    assert!(!judgement.passes());
    assert_eq!(judgement.verdicts[0].1, CaseVerdict::TimedOut(None));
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

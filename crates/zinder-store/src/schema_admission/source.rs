//! What an engine validated about a derived generation's source.
//!
//! It covers an observed trigger that retires a READY active generation at
//! an unchanged schema, the evidence a staged generation needs before it
//! replaces the active one, and the request a PostgreSQL derived writer
//! records so that its source-blind schema owner learns of either.
//!
//! None is a header fact. A trigger, source evidence, and a request are
//! observed beside the headers, in the same snapshot, and never change S or
//! F. The decision never infers any of them from a schema comparison.

use std::num::NonZeroU64;

use serde::Serialize;

use super::header::{StoreHeader, StoreIdentity};

/// An observed reason that a READY derived generation can no longer be
/// continued, although its header still admits the binary.
///
/// A trigger is evidence, never a schema comparison: the engine reports one
/// only when it observed the active generation's own source binding or
/// cursor disagree with the canonical source, and it keeps reporting it
/// until a replacement is promoted. Beside a READY active generation that
/// admits the binary it makes the writer replace that generation side by
/// side, at the same schema when nothing else changed, while readers keep
/// serving it. Without a trigger, a READY active generation that admits the
/// binary simply opens.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RebuildTrigger {
    /// The canonical replay contract differs from the one the active
    /// generation binds, so its data cannot be extended under the new
    /// contract.
    ReplayContractChanged,
    /// The canonical source no longer retains the event after the active
    /// generation's cursor, so its writer cannot follow it again.
    SourceCursorExpired,
    /// The active generation's cursor no longer resumes in the serving
    /// canonical store's event history: it carries another store's lineage,
    /// the event it numbers did not commit the cursor's tip there, or it
    /// records no lineage or tip at all ([`CursorHistory`]). The data was
    /// numbered by a history that is gone, or by one the engine can never
    /// confirm, so it is replaced even when the replay contract matches,
    /// the next event is retained, and the cursor's tip block is still on
    /// the source's branch.
    SourceHistoryReplaced,
    /// The active generation's recorded fence left the source's branch and
    /// the source can no longer move it back: no retained transition leads
    /// from that fence to the current branch.
    ///
    /// An ordinary reorg is no trigger. While the source retains the
    /// transitions from the fence to the current branch, the writer follows
    /// them, unwinding to the fork point, and the engine reports nothing.
    FenceDiverged,
}

impl RebuildTrigger {
    /// The trigger the active generation's validated cursor history
    /// requires, or `None` for a cursor verified in the serving history.
    #[must_use]
    pub const fn for_cursor_history(history: CursorHistory) -> Option<Self> {
        match history {
            CursorHistory::Verified => None,
            CursorHistory::LineageDiffers
            | CursorHistory::EventDiffers
            | CursorHistory::Unrecorded => Some(Self::SourceHistoryReplaced),
        }
    }
}

/// Whether a generation's source cursor resumes the serving canonical
/// store's event history, as the engine verified it.
///
/// A cursor resumes only the history that numbered it (ADR-0013 decision
/// 8): it must carry the serving store's lineage, and the event it numbers
/// must have committed the cursor's tip in that store. Only then do its
/// event sequence numbers mean anything beside the source's, so every
/// comparison of raw event numbers waits on [`Self::Verified`].
///
/// A materialized-view stage has one cursor for shared replay and one for
/// each consumer that follows its own. Any of them can lead into a history
/// the source abandoned while the others still verify, so the stage is
/// [`Self::Verified`] only when all of them are, with or without a READY
/// active generation. Otherwise the engine reports a failing one's verdict.
///
/// The engine compares recorded identifiers and does no cryptographic work;
/// it reports only the outcome, never the lineage or the tip itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CursorHistory {
    /// The cursor carries the serving store's lineage, and the event it
    /// numbers committed its tip there.
    Verified,
    /// The cursor carries another store's lineage: the canonical store was
    /// replaced or rebuilt since the generation recorded it.
    LineageDiffers,
    /// The cursor carries the serving store's lineage, but the event it
    /// numbers did not commit its tip there, as in a canonical store
    /// restored from a backup and then extended differently.
    EventDiffers,
    /// The generation's cursor record lacks the lineage or the tip it was
    /// committed with, so it can never be verified against any history.
    ///
    /// The engine reports it only when the record itself is missing those
    /// fields, never because a lookup failed; evidence it could not read is
    /// omitted instead. An unverifiable cursor is treated as one from a
    /// replaced history: a staged one is replaced, and the READY active
    /// one is retired by [`RebuildTrigger::SourceHistoryReplaced`].
    Unrecorded,
}

/// How the staged generation's chain fence compares with the READY active
/// generation's on the source's current branch, as the engine verified it.
///
/// It orders generations whose cursors belong to different histories, where
/// event numbers do not compare, such as a replacement of an active
/// generation whose source history was replaced: a stage at event 50 of the
/// new history may already be past an active generation at event 1000 of
/// the old one. For a materialized-view generation it also orders
/// generations whose verified cursors are level, because rows can lead the
/// cursor ([`TransitionProgress`]).
///
/// The engine compares published positions: the block a generation's rows
/// end at, which for a materialized-view generation in a multi-batch
/// transition is the last block that transition applied, not the fence its
/// event cursor records. An explicit [`Self::Behind`] never lets the stage
/// switch, whatever the event numbers say.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum FenceOrder {
    /// The staged fence is at or above the active fence.
    AtOrAhead,
    /// The staged fence is below the active fence.
    Behind,
    /// The active fence is not on the source's current branch, so no
    /// height on that branch orders it.
    ///
    /// An active generation built on a branch the restored or reorganized
    /// source abandoned, such as one at block 105 of a fork while the
    /// source now ends at block 104 of another, can never be overtaken by
    /// height. The stage is then placed only against the serving source's
    /// tip ([`SourceEvidence::with_source_tip_event`]): it is current once
    /// it applied the event that committed that tip, even when it is
    /// shorter than the abandoned fence, and catches up while it is
    /// behind. Without the tip its position stays unknown, so divergence
    /// alone never promotes a stage.
    ActiveOffBranch,
}

/// Whether a materialized-view generation's published rows stop at its
/// event cursor, as the engine read its transition record in the same
/// snapshot as the cursor.
///
/// A materialized-view transition wider than one replay batch publishes
/// rows batch by batch and advances the event cursor only with its last
/// batch, so while its transition record is present the rows lead the
/// cursor. Two generations at the same verified event can therefore
/// publish different positions. A wallet generation applies each event in
/// one commit, so its cursor is its position, and its engine reports no
/// progress. A record the engine could not read is omitted, never guessed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TransitionProgress {
    /// No transition record is present: every published row belongs to an
    /// event at or below the cursor.
    Finished,
    /// A transition record is present: the generation has published rows
    /// of the event after its cursor, and has not finished it.
    Unfinished,
}

/// Whether a materialized-view stage holds the history the READY active
/// generation's independently replayed consumers retain, as the engine
/// verified it in the same snapshot as both generations.
///
/// Some view consumers follow their own event cursor instead of the shared
/// replay cursor and keep their rows after the canonical store prunes the
/// events they came from. The reorg-incident log is one: it keeps every
/// incident it recorded, past chain-event retention. A replacement
/// generation replays only the events the source still retains, so its
/// rows and cursor for such a consumer can lack history the active
/// generation serves, which no replay can rebuild. The stage's own
/// [`SourceEvidence`] cursor says nothing about it.
///
/// The engine compares the rows the active generation retains for each
/// such consumer with the stage's. It verifies each such consumer's own
/// active cursor in the serving history, because that cursor can lead the
/// shared one into a history the source abandoned while the shared cursor
/// still verifies. A consumer whose cursor does not verify follows the
/// rules for another history below, whatever the shared cursor's verdict,
/// and the engine then never reports [`Self::Covered`] or
/// [`Self::Behind`]. When a consumer's cursor verifies, the engine also
/// compares it in the two generations. It reports [`Self::Covered`],
/// [`Self::Transferred`], or [`Self::Behind`] only on that comparison, and
/// omits the proof when it could not make it. Only a
/// materialized-view stage beside a READY active generation needs the
/// proof: a wallet engine reports none, and the decision ignores one there.
///
/// Such a consumer's cursor need not equal the shared replay cursor: the
/// reorg-incident log can lead block replay. The proof compares what each
/// consumer holds, never the two cursors with each other.
///
/// Replay covers history only within the history that numbered it. Beside
/// a READY active generation whose cursor belongs to another history, such
/// as the replacement of a generation whose canonical store was replaced,
/// the stage's replay cannot rebuild rows the active generation recorded
/// from the old history, so only [`Self::Transferred`] proves the history
/// held, and [`Self::Covered`] or [`Self::Behind`] proves nothing. Nothing
/// transfers it implicitly. The active consumer's cursor numbers events of
/// the old history, so the engine never copies it into the stage and never
/// compares it with the stage's.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ConsumerHistory {
    /// The stage's own replay covers it: every row the active generation
    /// retains for each such consumer is in the stage, and that consumer's
    /// cursor in the stage is at or past the active generation's, whether
    /// or not it is level with the stage's applied event.
    Covered,
    /// The stage holds a verified copy of every row the active generation
    /// retains for each such consumer that its own replay could not
    /// rebuild, and its replay brought each such consumer through the
    /// serving history up to the stage's position.
    ///
    /// Beside an active cursor verified in the serving history, each such
    /// cursor in the stage is also at or past the active generation's.
    /// Beside an active cursor from another history, the engine verifies
    /// that the stage preserves every row the active generation retains,
    /// and each such consumer keeps its own cursor in the serving history.
    /// The engine copies no event number from the old history and compares
    /// none with the stage's. In either case a consumer's cursor may still
    /// lead the stage's shared replay cursor.
    ///
    /// Across histories the rows' durable keys must also name the history.
    /// A key that is only an event number, as the reorg-incident log's is,
    /// would be overwritten once the serving history reaches that number,
    /// so the engine reports [`Self::Incomplete`] for such a consumer.
    Transferred,
    /// Such a consumer's cursor in the stage is behind the active
    /// generation's, and every row the stage lacks comes from an event the
    /// source still retains, so the stage's own replay can still reach it.
    /// Nothing is lost; the writer catches the consumer up.
    Behind,
    /// The proof describes an earlier state of the active generation, which
    /// has since recorded rows for such a consumer or advanced its cursor.
    Stale,
    /// The stage lacks rows the active generation retains for such a
    /// consumer whose events the source no longer retains, so no replay
    /// rebuilds them, or holds rows from another history under keys that the
    /// serving history can overwrite.
    Incomplete,
}

/// The READY active generation's source cursor, read in the same snapshot
/// as the staged generation it is compared with.
///
/// Its event number compares with the stage's only when the engine
/// verified the active cursor in the serving history too. Otherwise only a
/// [`FenceOrder`] places the stage against it, and without one the
/// position is unknown. When the active fence left the source's branch
/// ([`FenceOrder::ActiveOffBranch`]), the serving source's tip places the
/// stage instead, so a replacement shorter than an abandoned fork can
/// still become current.
///
/// For a materialized-view generation a verified event number at or past
/// this one is not enough, because rows can lead the cursor, through
/// several events when one synthetic transition spans them. The stage is
/// then current only on a comparison of published positions
/// ([`FenceOrder::AtOrAhead`], or [`FenceOrder::ActiveOffBranch`] with the
/// source's tip), or when this generation reports
/// [`TransitionProgress::Finished`]; and in every case only when the stage
/// itself reports [`TransitionProgress::Finished`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct ActiveCursor {
    history: CursorHistory,
    applied_event: u64,
    fence_order: Option<FenceOrder>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transition: Option<TransitionProgress>,
}

impl ActiveCursor {
    /// Describes an active generation whose cursor has `history` and that
    /// applied source events through `applied_event` of the history that
    /// numbered it.
    #[must_use]
    pub const fn new(history: CursorHistory, applied_event: u64) -> Self {
        Self {
            history,
            applied_event,
            fence_order: None,
            transition: None,
        }
    }

    /// Adds how the staged fence compares with this generation's fence on
    /// the source's current branch. It decides when the active cursor
    /// belongs to another history, and for a materialized-view generation
    /// when the stage's verified cursor is level with this one or past one
    /// whose transition is not [`TransitionProgress::Finished`].
    /// [`FenceOrder::Behind`] keeps the stage from switching everywhere;
    /// otherwise a lower verified stage event is behind, and a later one
    /// places a wallet stage.
    #[must_use]
    pub const fn with_fence_order(mut self, fence_order: FenceOrder) -> Self {
        self.fence_order = Some(fence_order);
        self
    }

    /// Adds whether this materialized-view generation's rows stop at its
    /// cursor. Beside a stage whose verified cursor is level with this one,
    /// and without a fence order, [`TransitionProgress::Unfinished`] leaves
    /// the stage behind and [`TransitionProgress::Finished`] places it.
    /// Beside a stage whose verified cursor is past this one,
    /// [`TransitionProgress::Finished`] places it, and anything else needs
    /// a fence order.
    #[must_use]
    pub const fn with_transition_progress(mut self, transition: TransitionProgress) -> Self {
        self.transition = Some(transition);
        self
    }

    /// The staged generation's position against this one, for a stage of
    /// `identity` that applied `staged_applied_event` of the serving
    /// history, beside a source whose tip was committed by
    /// `source_tip_event` of that same history, when the engine read it.
    ///
    /// Only numbers of one history are compared: the stage's with a
    /// verified active cursor's, or with the serving source's tip. An
    /// explicit [`FenceOrder::Behind`] decides first, and a lower verified
    /// event always leaves the stage behind. A materialized-view stage
    /// that this places [`SourceStanding::Current`] still needs its own
    /// finished transition ([`SourceEvidence::standing`]).
    const fn standing_of(
        self,
        identity: StoreIdentity,
        staged_applied_event: u64,
        source_tip_event: Option<u64>,
    ) -> SourceStanding {
        let views = matches!(identity, StoreIdentity::MaterializedViews);
        match (self.history, self.fence_order) {
            (_, Some(FenceOrder::Behind)) => SourceStanding::BehindActive,
            (CursorHistory::Verified, _) if staged_applied_event < self.applied_event => {
                SourceStanding::BehindActive
            }
            // A wallet cursor is its position.
            (CursorHistory::Verified, _) if !views => SourceStanding::Current,
            (CursorHistory::Verified, _) if staged_applied_event == self.applied_event => {
                self.level_view_standing(staged_applied_event, source_tip_event)
            }
            (CursorHistory::Verified, _) => {
                self.later_view_standing(staged_applied_event, source_tip_event)
            }
            (_, Some(FenceOrder::AtOrAhead)) => SourceStanding::Current,
            (_, Some(FenceOrder::ActiveOffBranch)) => {
                off_branch_standing(staged_applied_event, source_tip_event)
            }
            (_, None) => SourceStanding::Unknown,
        }
    }

    /// The position of a materialized-view stage whose verified cursor is
    /// level with this verified one. Rows can lead a view cursor, so the
    /// level cursor proves nothing alone: a comparison of published
    /// positions decides, or else this generation's transition progress,
    /// and without either the position is unknown.
    const fn level_view_standing(
        self,
        staged_applied_event: u64,
        source_tip_event: Option<u64>,
    ) -> SourceStanding {
        match (self.fence_order, self.transition) {
            (Some(FenceOrder::AtOrAhead), _) | (None, Some(TransitionProgress::Finished)) => {
                SourceStanding::Current
            }
            (Some(FenceOrder::ActiveOffBranch), _) => {
                off_branch_standing(staged_applied_event, source_tip_event)
            }
            // The active generation published part of the next event.
            (_, Some(TransitionProgress::Unfinished)) => SourceStanding::BehindActive,
            _ => SourceStanding::Unknown,
        }
    }

    /// The position of a materialized-view stage whose verified cursor is
    /// past this verified one.
    ///
    /// One synthetic view transition can span several events, and the
    /// active generation's rows can lead its cursor through all of them, so
    /// a later event places the stage only beside an active generation that
    /// reports [`TransitionProgress::Finished`]. Beside an unfinished or
    /// unreported transition only an explicit published position decides:
    /// [`FenceOrder::AtOrAhead`], or [`FenceOrder::ActiveOffBranch`] with
    /// the source's tip. Otherwise the position is unknown.
    const fn later_view_standing(
        self,
        staged_applied_event: u64,
        source_tip_event: Option<u64>,
    ) -> SourceStanding {
        match (self.fence_order, self.transition) {
            (Some(FenceOrder::AtOrAhead), _) | (_, Some(TransitionProgress::Finished)) => {
                SourceStanding::Current
            }
            (Some(FenceOrder::ActiveOffBranch), _) => {
                off_branch_standing(staged_applied_event, source_tip_event)
            }
            _ => SourceStanding::Unknown,
        }
    }
}

/// A stage's standing against the serving source's tip when the READY
/// active generation's fence left the source's branch
/// ([`FenceOrder::ActiveOffBranch`]).
const fn off_branch_standing(
    staged_applied_event: u64,
    source_tip_event: Option<u64>,
) -> SourceStanding {
    match source_tip_event {
        Some(tip) if staged_applied_event == tip => SourceStanding::Current,
        Some(tip) if staged_applied_event < tip => SourceStanding::BehindSource,
        // A tip below the stage's own applied event was read before the
        // stage advanced: it proves nothing.
        Some(_) | None => SourceStanding::Unknown,
    }
}

/// How a generation's recorded source fence and replay binding compare with
/// the canonical source the writer observed, and, for a materialized-view
/// generation, whether its own replay stopped.
///
/// A materialized-view generation records a terminal replay-stop marker
/// when its replay meets a transition it can never finish. Its cursor,
/// fence, and replay contract can still match the source afterwards, so
/// the marker is a binding outcome of its own. For such a generation the
/// engine reads the marker in the same snapshot as the cursor, and reports
/// [`Self::Matches`], [`Self::FenceReorganized`], [`Self::FenceDiverged`],
/// or [`Self::ReplayContractDiffers`] only after it found the marker
/// absent. When the marker is present it reports [`Self::ReplayStopped`],
/// whatever the fence and contract say. When it cannot read the marker it
/// omits the evidence, so the stage's standing is unknown and nothing
/// switches. A wallet generation has no such marker and never reports
/// [`Self::ReplayStopped`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SourceBinding {
    /// The generation's recorded fence is on the source's current branch,
    /// and it binds the source's replay contract.
    Matches,
    /// The generation's recorded fence is not on the source's current
    /// branch and the generation cannot follow the source back to it: no
    /// retained transition leads from the fence to the current branch, or
    /// the generation lacks the undo data to unwind to the fork point. A
    /// fence ahead of the source is diverged too.
    FenceDiverged,
    /// The generation binds another replay contract than the source.
    ReplayContractDiffers,
    /// The generation's recorded fence left the source's current branch in
    /// a reorg its writer can follow: the source retains every transition
    /// from the fence to the current branch, and the generation keeps the
    /// undo data to unwind to the fork point. Like an ordinary reorg of the
    /// active generation, it is no reason to replace the generation.
    FenceReorganized,
    /// A materialized-view generation's replay-stop marker is present. The
    /// marker is terminal: no later write clears it and replay never
    /// resumes, so the generation can never serve its views again. A fresh
    /// generation replaces it, even when its cursor, fence, and replay
    /// contract all match the source.
    ReplayStopped,
}

/// The derived writer's validation of a staged generation against its
/// canonical source, read in the same snapshot as the generation it
/// describes.
///
/// The engine reports it with
/// [`super::StoreObservation::with_staged_source_evidence`] beside the
/// staged generation it read in the same snapshot, so it describes exactly
/// that observed generation and is never carried to another one. The engine
/// builds it only from a validated read of the source: the stage cursor's
/// [`CursorHistory`], the binding of the generation's recorded fence and
/// replay contract, or for a materialized-view generation its replay-stop
/// marker ([`SourceBinding::ReplayStopped`]), the last source event the generation applied, the
/// oldest event the source still retains, optionally the event that
/// committed the source's tip, the READY active generation's
/// [`ActiveCursor`], and for a materialized-view generation its
/// [`TransitionProgress`] and its [`ConsumerHistory`] against the READY
/// active generation. The cursor history is required, so no
/// evidence exists without an explicit verdict on it. Evidence the engine
/// could not validate is omitted, never guessed, and an omitted fact is
/// unknown. A role that cannot read the source, such as a PostgreSQL schema
/// owner, omits it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct SourceEvidence {
    history: CursorHistory,
    binding: SourceBinding,
    applied_event: u64,
    oldest_retained_event: NonZeroU64,
    source_tip_event: Option<u64>,
    active_cursor: Option<ActiveCursor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    transition: Option<TransitionProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    consumer_history: Option<ConsumerHistory>,
}

impl SourceEvidence {
    /// Describes a generation whose cursor has `history` and `binding`, and
    /// that applied source events through `applied_event`, beside a source
    /// whose oldest retained event is `oldest_retained_event`. A source
    /// always retains at least one event sequence, so the floor is nonzero.
    #[must_use]
    pub const fn new(
        history: CursorHistory,
        binding: SourceBinding,
        applied_event: u64,
        oldest_retained_event: NonZeroU64,
    ) -> Self {
        Self {
            history,
            binding,
            applied_event,
            oldest_retained_event,
            source_tip_event: None,
            active_cursor: None,
            transition: None,
            consumer_history: None,
        }
    }

    /// Adds the READY active generation's cursor, read in the same
    /// snapshot. Without it, or without a comparable position in it,
    /// promotion beside a READY active generation is never safe, because the
    /// switch could move readers backwards.
    #[must_use]
    pub const fn with_active_cursor(mut self, active_cursor: ActiveCursor) -> Self {
        self.active_cursor = Some(active_cursor);
        self
    }

    /// Adds the event that committed the serving source's tip, read in the
    /// same snapshot and numbered by the serving history, like the stage's
    /// applied event when its history is [`CursorHistory::Verified`].
    ///
    /// It decides only beside an active fence that is
    /// [`FenceOrder::ActiveOffBranch`] whose position the event numbers do
    /// not settle: an active cursor from another history, or a verified
    /// materialized-view cursor level with the stage's, or below it without
    /// a finished transition. The stage is then current exactly when it
    /// applied this event, and behind the source while it applied less.
    /// Everywhere else it changes nothing.
    #[must_use]
    pub const fn with_source_tip_event(mut self, source_tip_event: u64) -> Self {
        self.source_tip_event = Some(source_tip_event);
        self
    }

    /// Adds whether this materialized-view stage's rows stop at its
    /// cursor, read in the same snapshot.
    ///
    /// A stage that reports [`TransitionProgress::Unfinished`] is partway
    /// through a transition and never switches until its writer finishes
    /// it ([`SourceStanding::TransitionUnfinished`]). A materialized-view
    /// stage is current only when it reports
    /// [`TransitionProgress::Finished`], whatever placed it, with or
    /// without a READY active generation. Without this progress it is
    /// [`SourceStanding::Unknown`] wherever it would otherwise be current.
    #[must_use]
    pub const fn with_transition_progress(mut self, transition: TransitionProgress) -> Self {
        self.transition = Some(transition);
        self
    }

    /// Adds whether this materialized-view stage holds the history the READY
    /// active generation's independently replayed consumers retain, read in
    /// the same snapshot as both generations.
    ///
    /// Beside a READY active generation, a materialized-view stage that
    /// would otherwise be current is current only on
    /// [`ConsumerHistory::Transferred`], or on [`ConsumerHistory::Covered`]
    /// when the active cursor is [`CursorHistory::Verified`]. On
    /// [`ConsumerHistory::Behind`] beside such a cursor it is
    /// [`SourceStanding::ConsumerHistoryBehind`]. Otherwise, without the
    /// proof, or on [`ConsumerHistory::Stale`] or
    /// [`ConsumerHistory::Incomplete`], it is
    /// [`SourceStanding::ConsumerHistoryUnproven`]. It changes nothing for a
    /// wallet stage, for a stage beside no READY active generation, or for
    /// any other standing.
    #[must_use]
    pub const fn with_consumer_history(mut self, consumer_history: ConsumerHistory) -> Self {
        self.consumer_history = Some(consumer_history);
        self
    }

    /// Classifies the evidence for a generation of `identity`.
    /// `active_ready` says whether the active generation beside it is READY
    /// and therefore serving a position the staged generation must not fall
    /// behind.
    ///
    /// A stopped replay decides first: it describes the generation itself,
    /// so no verdict on its source can make it current again. The cursor
    /// history decides next, because no event number means anything
    /// outside the history that numbered it. The binding decides next, then
    /// whether the cursor can advance and the source still
    /// retains its next event, then a recoverable reorg of the generation's
    /// own fence, then an unfinished transition of the stage, and only then
    /// the position against the READY active generation. `identity` matters
    /// only there: a verified cursor at or past the active one places a
    /// wallet stage, and a materialized-view stage needs more
    /// ([`ActiveCursor`]). Last, a materialized-view stage placed current
    /// is current only when it reports [`TransitionProgress::Finished`],
    /// and is otherwise unknown; beside a READY active generation it is
    /// then current only on a proven [`ConsumerHistory`], behind on a
    /// replayable lag, and otherwise
    /// [`SourceStanding::ConsumerHistoryUnproven`]. No earlier verdict
    /// depends on that proof.
    #[must_use]
    pub const fn standing(self, identity: StoreIdentity, active_ready: bool) -> SourceStanding {
        if matches!(self.binding, SourceBinding::ReplayStopped) {
            return SourceStanding::ReplayStopped;
        }
        match self.history {
            CursorHistory::LineageDiffers => return SourceStanding::LineageDiffers,
            CursorHistory::EventDiffers => return SourceStanding::CursorEventDiffers,
            CursorHistory::Unrecorded => return SourceStanding::CursorUnrecorded,
            CursorHistory::Verified => {}
        }
        match self.binding {
            SourceBinding::FenceDiverged => return SourceStanding::FenceDiverged,
            SourceBinding::ReplayContractDiffers => return SourceStanding::ReplayContractDiffers,
            SourceBinding::Matches
            | SourceBinding::FenceReorganized
            | SourceBinding::ReplayStopped => {}
        }
        let Some(next_event) = self.applied_event.checked_add(1) else {
            return SourceStanding::CursorExhausted;
        };
        if self.oldest_retained_event.get() > next_event {
            return SourceStanding::CursorExpired;
        }
        // A stage on an abandoned branch has no position on the current one
        // until its writer unwinds it, so no event number places it.
        if matches!(self.binding, SourceBinding::FenceReorganized) {
            return SourceStanding::FenceReorganized;
        }
        // A stage partway through a transition serves rows of an event it
        // has not finished, so it switches only once its writer finishes it.
        if matches!(self.transition, Some(TransitionProgress::Unfinished)) {
            return SourceStanding::TransitionUnfinished;
        }
        let position = match (active_ready, self.active_cursor) {
            (false, _) => SourceStanding::Current,
            (true, None) => SourceStanding::Unknown,
            (true, Some(active)) => {
                active.standing_of(identity, self.applied_event, self.source_tip_event)
            }
        };
        if !matches!(position, SourceStanding::Current) {
            return position;
        }
        let views = matches!(identity, StoreIdentity::MaterializedViews);
        // A materialized-view stage's rows match its cursor only when its
        // engine read no transition record, so it switches only on that.
        if views && !matches!(self.transition, Some(TransitionProgress::Finished)) {
            return SourceStanding::Unknown;
        }
        if !(views && active_ready) {
            return SourceStanding::Current;
        }
        // Replacing a serving view generation must not drop the history its
        // independently replayed consumers retain past source retention.
        // Replay reaches only the history that numbered the active cursor,
        // so across histories only a verified transfer proves it.
        let same_history = matches!(
            self.active_cursor,
            Some(ActiveCursor {
                history: CursorHistory::Verified,
                ..
            })
        );
        match self.consumer_history {
            Some(ConsumerHistory::Transferred) => SourceStanding::Current,
            Some(ConsumerHistory::Covered) if same_history => SourceStanding::Current,
            Some(ConsumerHistory::Behind) if same_history => SourceStanding::ConsumerHistoryBehind,
            None
            | Some(
                ConsumerHistory::Covered
                | ConsumerHistory::Behind
                | ConsumerHistory::Stale
                | ConsumerHistory::Incomplete,
            ) => SourceStanding::ConsumerHistoryUnproven,
        }
    }
}

/// What a staged generation's source evidence permits.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SourceStanding {
    /// No validated evidence, which includes a materialized-view stage
    /// whose replay-stop marker the engine could not read, or evidence
    /// that omits the READY active
    /// generation's position or cannot compare with it: an active cursor
    /// from another history without a [`FenceOrder`], or with
    /// [`FenceOrder::ActiveOffBranch`] but no source tip at or above the
    /// stage's applied event. Beside a materialized-view active generation
    /// whose verified cursor is level with the stage's, it is also neither
    /// a comparison of published positions nor the active generation's
    /// [`TransitionProgress::Finished`], and beside one whose verified
    /// cursor is below the stage's, neither that comparison nor that
    /// progress. A materialized-view stage that does not report
    /// [`TransitionProgress::Finished`] is unknown wherever it would
    /// otherwise be current, with or without a READY active generation.
    /// Nothing switches on it; the writer validates first.
    Unknown,
    /// Verified in the serving history, bound to the source, its next event
    /// retained, and at or past the READY active generation, or at the
    /// serving source's tip when the active fence left the source's branch:
    /// the writer may switch, after revalidating under exclusivity. A
    /// materialized-view stage is current only when it also reports
    /// [`TransitionProgress::Finished`], and beside a READY active
    /// generation a proven [`ConsumerHistory`].
    Current,
    /// Verified in the serving history, bound to the source, and its next
    /// event retained, but behind the READY active generation: switching
    /// would move readers backwards, so the writer catches it up first.
    /// The engine's explicit [`FenceOrder::Behind`] says so whatever the
    /// event numbers say, and so does a materialized-view active generation
    /// at the stage's verified event whose transition is
    /// [`TransitionProgress::Unfinished`], because its rows lead its cursor.
    BehindActive,
    /// Verified in the serving history, bound to the source, and its next
    /// event retained, but the READY active generation's fence left the
    /// source's branch and the stage has not yet applied the event that
    /// committed the source's tip. Switching now would serve a position
    /// the source has already passed, so the writer catches it up first.
    BehindSource,
    /// The source no longer retains the event after the generation's
    /// cursor: the oldest retained event is above the cursor plus one. It
    /// can never catch up, so a fresh generation replaces it.
    CursorExpired,
    /// The generation's cursor is the largest event sequence and cannot
    /// advance. A fresh generation replaces it.
    CursorExhausted,
    /// The generation's recorded fence left the source's branch and the
    /// generation cannot follow the source back ([`SourceBinding::FenceDiverged`]).
    /// A fresh generation replaces it.
    FenceDiverged,
    /// Verified in the serving history, bound to the source's replay
    /// contract, and its next event retained, but its recorded fence is on
    /// a branch the source abandoned in a reorg the writer can follow
    /// ([`SourceBinding::FenceReorganized`]). Until the writer unwinds it to
    /// the fork point and applies the current branch, it has no position
    /// on that branch, so it is caught up first even when its event number
    /// is level with or past the READY active generation's, or no active
    /// generation is READY. It is never replaced for the reorg alone, and
    /// never switches before its writer revalidates it.
    FenceReorganized,
    /// Verified in the serving history, bound to the source, and its next
    /// event retained, but the materialized-view stage is partway through a
    /// multi-batch transition ([`TransitionProgress::Unfinished`]): its rows
    /// lead its cursor into an event it has not finished. It never switches
    /// mid-transition, so the writer finishes the transition first. It is
    /// never replaced for that alone.
    TransitionUnfinished,
    /// A materialized-view stage that would otherwise be current beside a
    /// READY active generation whose verified cursor shares its history,
    /// but whose independently replayed consumer is
    /// [`ConsumerHistory::Behind`]: every row it lacks is still retained
    /// by the source, so the writer catches it up first. It is never
    /// replaced for that alone.
    ConsumerHistoryBehind,
    /// A materialized-view stage that would otherwise be current beside a
    /// READY active generation, but whose [`ConsumerHistory`] is omitted,
    /// [`ConsumerHistory::Stale`], or [`ConsumerHistory::Incomplete`], or,
    /// beside an active cursor from another history, anything but
    /// [`ConsumerHistory::Transferred`]. Promoting it could drop history
    /// the active generation's independently replayed consumers serve, such
    /// as reorg incidents whose events the source pruned, so it never
    /// switches, and the writer validates it again. It is never replaced
    /// for that alone, because a fresh generation replays the same retained
    /// events. A stage whose history is lost stays unpromoted until a
    /// verified transfer is reported, while the READY active generation
    /// keeps serving.
    ConsumerHistoryUnproven,
    /// The materialized-view generation's terminal replay-stop marker is
    /// present ([`SourceBinding::ReplayStopped`]). Its views can never be
    /// served again, whatever its cursor and binding say, so a fresh
    /// generation replaces it, finished or not.
    ReplayStopped,
    /// The generation binds another replay contract. A fresh generation
    /// replaces it.
    ReplayContractDiffers,
    /// The generation's cursor carries another canonical store's lineage.
    /// A fresh generation replaces it.
    LineageDiffers,
    /// The event the generation's cursor numbers did not commit its tip in
    /// the serving canonical store. A fresh generation replaces it.
    CursorEventDiffers,
    /// The generation records no lineage or tip for its cursor, so it can
    /// never be verified. A fresh generation replaces it.
    CursorUnrecorded,
}

impl SourceStanding {
    /// Whether the generation can never become current and must be replaced
    /// by a fresh one.
    #[must_use]
    pub const fn requires_fresh_generation(self) -> bool {
        match self {
            Self::CursorExpired
            | Self::CursorExhausted
            | Self::FenceDiverged
            | Self::ReplayContractDiffers
            | Self::LineageDiffers
            | Self::CursorEventDiffers
            | Self::CursorUnrecorded
            | Self::ReplayStopped => true,
            Self::Unknown
            | Self::Current
            | Self::BehindActive
            | Self::BehindSource
            | Self::FenceReorganized
            | Self::TransitionUnfinished
            | Self::ConsumerHistoryBehind
            | Self::ConsumerHistoryUnproven => false,
        }
    }
}

/// A PostgreSQL derived writer's request that the schema owner stage a fresh
/// generation at an exact target header in place of the observed pair's
/// staged slot.
///
/// The owner cannot read the canonical source, so it never observes a
/// [`RebuildTrigger`] or [`SourceEvidence`]. When the writer's own
/// observation requires a fresh generation that only the owner can stage,
/// the writer performs [`super::SchemaWork::RequestReplacement`]: one
/// atomic `UPDATE` of the owner-provisioned active-generation pointer
/// records this request bound to the observed pair. It commits only while
/// the writer's fence is still the current one, the pointer still names the
/// active and staged generations the writer assessed, and the pointer
/// records no request, exactly as the writer observed. The owner reads the
/// request in its own snapshot and stages a fresh generation at exactly
/// [`Self::target`] ([`super::SchemaWork::PrepareRebuild`]). Its pointer
/// update clears that exact request in the same transaction, and commits
/// only while the pointer still names the pair and records the request the
/// owner observed. Generation names are never reused, so a pointer that
/// names the same pair has not been staged since. A guard that fails
/// changes nothing, and the role assesses again. A stale writer therefore
/// never overwrites another writer's request, no writer records a second
/// one, and the owner never clears a request it did not stage. The engine
/// reports a request only while the pointer still names the pair it was
/// recorded against.
///
/// The target is the writer's, never recomputed by the owner: a writer and
/// an owner built for the same schema may declare different floors, and the
/// owner stages the header the writer asked for. The decision validates the
/// target against the observed pair before anything honors it
/// ([`RequestDefect`]): it names the store's identity and network; a
/// [`ReplacementReason::RebuildTrigger`] request is recorded beside no
/// staged generation and targets exactly the READY active header, floor
/// included; a [`ReplacementReason::StagedSource`] request targets the
/// stage's schema, never below a READY active generation's floor, and
/// exactly the active header when the stage has the active schema.
///
/// A [`ReplacementReason::RebuildTrigger`] request retires the READY active
/// generation it was recorded beside, as the trigger does for the writer. A
/// [`ReplacementReason::StagedSource`] request names only the stage, so it
/// retires the active generation only when the stage has the active schema,
/// which exists only to replace it. Beside a newer stage with a valid
/// header, such as a newer binary's upgrade, the active generation keeps
/// opening for every binary it admits, and only an owner built for the
/// stage's schema acts on the request. Beside no stage, a stage without a
/// valid header, or one below the active schema, the request names nothing
/// any release stages: the writer and owner of every binary the READY
/// active generation admits refuse, on the orphan request
/// ([`RequestDefect::StagedSourceWithoutStage`]) or on the unusable stage,
/// while its readers keep serving it. The engine also stops reporting a
/// request once it observes the active generation's readiness again.
///
/// A request is not evidence. It never changes the staged generation's
/// [`SourceStanding`], never admits or promotes a generation, and grants
/// the owner no access to the source: it only names the fresh generation
/// the writer asked for and why. A `RocksDB` writer stages its own
/// replacement, so no `RocksDB` engine records one.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct ReplacementRequest {
    target: StoreHeader,
    reason: ReplacementReason,
}

impl ReplacementRequest {
    /// A request for a fresh generation at `target`, which an observed
    /// trigger requires.
    #[must_use]
    pub const fn for_trigger(target: StoreHeader, trigger: RebuildTrigger) -> Self {
        Self {
            target,
            reason: ReplacementReason::RebuildTrigger(trigger),
        }
    }

    /// A request for a fresh generation at `target`, in place of a staged
    /// generation whose validated standing shows it can never become
    /// current, or `None` for a standing that does not require a fresh
    /// generation.
    #[must_use]
    pub const fn for_staged_source(target: StoreHeader, standing: SourceStanding) -> Option<Self> {
        if standing.requires_fresh_generation() {
            Some(Self {
                target,
                reason: ReplacementReason::StagedSource(standing),
            })
        } else {
            None
        }
    }

    /// The request a writer that observed `reason` records for `target`.
    pub(super) const fn new(target: StoreHeader, reason: ReplacementReason) -> Self {
        Self { target, reason }
    }

    /// The header of the fresh generation the owner stages.
    #[must_use]
    pub const fn target(self) -> StoreHeader {
        self.target
    }

    /// Why the writer asked for it.
    #[must_use]
    pub const fn reason(self) -> ReplacementReason {
        self.reason
    }
}

/// Why a PostgreSQL derived writer asked for a fresh generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReplacementReason {
    /// The writer observed this trigger retire the READY active generation.
    RebuildTrigger(RebuildTrigger),
    /// The writer validated that the staged generation can never become
    /// current, with this standing. Build a request for it with
    /// [`ReplacementRequest::for_staged_source`].
    #[non_exhaustive]
    StagedSource(SourceStanding),
}

/// Why a recorded [`ReplacementRequest`] does not fit the pair it is bound
/// to.
///
/// No release's writer records such a request, so nothing honors it: the
/// roles that would act on it refuse until it is cleared, while readers of
/// a READY active generation that admits them keep serving it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RequestDefect {
    /// The target names another store identity or network.
    ForeignTarget,
    /// A [`ReplacementReason::RebuildTrigger`] request beside a staged
    /// generation. A writer requests the trigger's replacement only when no
    /// stage exists, and staging clears it.
    TriggerBesideStage,
    /// The target's schema is not the one the replacement has: the active
    /// schema for a trigger, or the stage's schema for a staged generation.
    SchemaDiffers,
    /// A replacement of the active generation whose target floor differs
    /// from the active floor. A replacement keeps the active header, so
    /// promoting it would change which binaries the store admits.
    FloorDiffers,
    /// A replacement of a newer staged generation whose target floor is
    /// below the READY active generation's floor. Promoting it would admit
    /// binaries the published generation refuses.
    FloorBelowActive,
    /// A [`ReplacementReason::StagedSource`] request beside no staged
    /// generation. A writer records one only against the stage it
    /// validated, and the request is bound to that pair, so an orphan
    /// describes a stage the store does not hold and nothing stages on it.
    StagedSourceWithoutStage,
    /// A [`ReplacementReason::RebuildTrigger`] request beside an active
    /// generation that is not READY and no staged generation. A trigger
    /// retires only a READY active generation, so no writer records one
    /// there; left in place, it would retire the first generation as soon
    /// as its population marked it READY.
    TriggerBesideUnfinished,
}

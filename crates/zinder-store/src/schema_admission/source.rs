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
}

/// How a generation's recorded source fence and replay binding compare with
/// the canonical source the writer observed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SourceBinding {
    /// The generation's recorded fence is on the source's current branch,
    /// and it binds the source's replay contract.
    Matches,
    /// The generation's recorded fence is not on the source's current
    /// branch, or is ahead of the source.
    FenceDiverged,
    /// The generation binds another replay contract than the source.
    ReplayContractDiffers,
}

/// The derived writer's validation of a staged generation against its
/// canonical source, read in the same snapshot as the generation it
/// describes.
///
/// The engine reports it with
/// [`super::StoreObservation::with_staged_source_evidence`] beside the
/// staged generation it read in the same snapshot, so it describes exactly
/// that observed generation and is never carried to another one. The engine
/// builds it only from a validated read of the source: the binding of the
/// generation's recorded fence and replay contract, the last source event
/// the generation applied, the oldest event the source still retains, and
/// the last event the READY active generation applied. Evidence the engine
/// could not validate is omitted, never guessed, and an omitted fact is
/// unknown. A role that cannot read the source, such as a PostgreSQL schema
/// owner, omits it.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct SourceEvidence {
    binding: SourceBinding,
    applied_event: u64,
    oldest_retained_event: NonZeroU64,
    active_applied_event: Option<u64>,
}

impl SourceEvidence {
    /// Describes a generation with `binding` that applied source events
    /// through `applied_event`, beside a source whose oldest retained event
    /// is `oldest_retained_event`. A source always retains at least one
    /// event sequence, so the floor is nonzero.
    #[must_use]
    pub const fn new(
        binding: SourceBinding,
        applied_event: u64,
        oldest_retained_event: NonZeroU64,
    ) -> Self {
        Self {
            binding,
            applied_event,
            oldest_retained_event,
            active_applied_event: None,
        }
    }

    /// Adds the last source event the READY active generation applied,
    /// read in the same snapshot. Without it, promotion beside a READY
    /// active generation is never safe, because the switch could move
    /// readers backwards.
    #[must_use]
    pub const fn with_active_applied_event(mut self, active_applied_event: u64) -> Self {
        self.active_applied_event = Some(active_applied_event);
        self
    }

    /// Classifies the evidence. `active_ready` says whether the active
    /// generation beside it is READY and therefore serving a position the
    /// staged generation must not fall behind.
    ///
    /// The binding decides first, then whether the source still retains the
    /// next event, then the position against the READY active generation.
    #[must_use]
    pub const fn standing(self, active_ready: bool) -> SourceStanding {
        match self.binding {
            SourceBinding::FenceDiverged => return SourceStanding::FenceDiverged,
            SourceBinding::ReplayContractDiffers => return SourceStanding::ReplayContractDiffers,
            SourceBinding::Matches => {}
        }
        let Some(next_event) = self.applied_event.checked_add(1) else {
            return SourceStanding::CursorExhausted;
        };
        if self.oldest_retained_event.get() > next_event {
            return SourceStanding::CursorExpired;
        }
        match (active_ready, self.active_applied_event) {
            (true, None) => SourceStanding::Unknown,
            (true, Some(active)) if self.applied_event < active => SourceStanding::BehindActive,
            (false, _) | (true, Some(_)) => SourceStanding::Current,
        }
    }
}

/// What a staged generation's source evidence permits.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SourceStanding {
    /// No validated evidence, or evidence that omits the READY active
    /// generation's position. Nothing switches on it; the writer validates
    /// first.
    Unknown,
    /// Bound to the source, its next event retained, and at or past the
    /// READY active generation: the writer may switch, after revalidating
    /// under exclusivity.
    Current,
    /// Bound to the source and its next event retained, but behind the
    /// READY active generation: switching would move readers backwards, so
    /// the writer catches it up first.
    BehindActive,
    /// The source no longer retains the event after the generation's
    /// cursor: the oldest retained event is above the cursor plus one. It
    /// can never catch up, so a fresh generation replaces it.
    CursorExpired,
    /// The generation's cursor is the largest event sequence and cannot
    /// advance. A fresh generation replaces it.
    CursorExhausted,
    /// The generation's recorded fence left the source's branch. A fresh
    /// generation replaces it.
    FenceDiverged,
    /// The generation binds another replay contract. A fresh generation
    /// replaces it.
    ReplayContractDiffers,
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
            | Self::ReplayContractDiffers => true,
            Self::Unknown | Self::Current | Self::BehindActive => false,
        }
    }
}

/// A PostgreSQL derived writer's request that the schema owner stage a fresh
/// generation in place of the observed pair's staged slot.
///
/// The owner cannot read the canonical source, so it never observes a
/// [`RebuildTrigger`] or [`SourceEvidence`]. When the writer's own
/// observation requires a fresh generation that only the owner can stage,
/// the writer performs [`super::SchemaWork::RequestReplacement`]: with DML
/// on the owner-provisioned active-generation pointer, and only while the
/// pointer still names the active and staged generations it assessed, it
/// records this request bound to that pair. The owner reads it in its own
/// snapshot and stages the fresh generation
/// ([`super::SchemaWork::PrepareRebuild`]), whose pointer update clears the
/// request in the same transaction. The engine reports a request only while
/// the pointer still names the pair it was recorded against.
///
/// A [`Self::RebuildTrigger`] request retires the READY active generation
/// it was recorded beside, as the trigger does for the writer. A
/// [`Self::StagedSource`] request names only the stage, so it retires the
/// active generation only when the stage has the active schema, which
/// exists only to replace it. Beside a newer stage, such as a newer
/// binary's upgrade, the active generation keeps opening for every binary
/// it admits, and only an owner built for the stage's schema acts on the
/// request. The engine also stops reporting a request once it observes the
/// active generation's readiness again.
///
/// A request is not evidence. It never changes the staged generation's
/// [`SourceStanding`], never admits or promotes a generation, and grants
/// the owner no access to the source: it only names the fresh generation
/// the writer asked for and why. A `RocksDB` writer stages its own
/// replacement, so no `RocksDB` engine records one.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReplacementRequest {
    /// The writer observed this trigger retire the READY active generation.
    RebuildTrigger(RebuildTrigger),
    /// The writer validated that the staged generation can never become
    /// current, with this standing. Build it with
    /// [`Self::for_staged_source`].
    #[non_exhaustive]
    StagedSource(SourceStanding),
}

impl ReplacementRequest {
    /// A request for the fresh generation an observed trigger requires.
    #[must_use]
    pub const fn for_trigger(trigger: RebuildTrigger) -> Self {
        Self::RebuildTrigger(trigger)
    }

    /// A request to replace a staged generation whose validated standing
    /// shows it can never become current, or `None` for a standing that
    /// does not require a fresh generation.
    #[must_use]
    pub const fn for_staged_source(standing: SourceStanding) -> Option<Self> {
        if standing.requires_fresh_generation() {
            Some(Self::StagedSource(standing))
        } else {
            None
        }
    }

    /// Whether the request describes the staged generation, which it can
    /// only do beside one.
    pub(super) const fn names_staged_generation(self) -> bool {
        matches!(self, Self::StagedSource(_))
    }
}

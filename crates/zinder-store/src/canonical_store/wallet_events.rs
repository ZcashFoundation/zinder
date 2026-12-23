//! Authenticated wallet chain-event projection from canonical retained events.

use std::num::NonZeroU32;

use zinder_core::{BlockHeight, BlockHeightRange, ChainEpoch, ChainEpochId};

use crate::{
    ArtifactFamily, ChainEpochCommitted, ChainEvent, ChainEventEnvelope, ChainEventHistoryRequest,
    ChainEventStreamFamily, ChainEventStreamResume, ChainEventsResumePoint, ChainRangeReverted,
    EventStreamStartPosition, StoreLineageId, StreamCursorError, StreamCursorTokenV1,
    chain_event_family_tip,
    format::{
        CHAIN_EVENT_LOCATOR_MAX, ChainEventCursorAnchor, ChainEventCursorPayload, ChainEventLocator,
    },
};

use super::{
    CanonicalEventKind, CanonicalRetainedEvent, CanonicalStoreError, RocksDbCanonicalSecondary,
    displaced_archive::first_displaced_block_hash_after_event_opt,
    event_lifecycle::{
        canonical_event_retention_floor_for_logical_epoch_opt,
        canonical_event_retention_floor_from_db_opt, read_retained_event_from_db_opt,
    },
    reader::{CanonicalServingRead, read_block_header_at, read_chain_epoch, read_chain_epoch_at},
};

impl RocksDbCanonicalSecondary {
    /// Projects retained canonical transitions into authenticated wallet events.
    pub fn wallet_chain_event_history(
        &self,
        request: ChainEventHistoryRequest<'_>,
    ) -> Result<Vec<ChainEventEnvelope>, CanonicalStoreError> {
        wallet_chain_event_history(self, self.cursor_auth_key, request)
    }

    /// Reads the admitted epoch together with the cursor that resumes
    /// `family`'s stream exactly after it.
    ///
    /// The cursor carries the head event sequence, so the stream delivers
    /// every transition committed after the epoch and none before it.
    pub fn wallet_chain_event_resume_point(
        &self,
        family: ChainEventStreamFamily,
    ) -> Result<ChainEventsResumePoint, CanonicalStoreError> {
        wallet_chain_event_resume_point(self, self.cursor_auth_key, family)
    }

    /// Resolves and authenticates one wallet subscription start position.
    pub fn resolve_wallet_chain_event_stream_start(
        &self,
        start: &EventStreamStartPosition,
        requested_family: ChainEventStreamFamily,
    ) -> Result<ChainEventStreamResume, CanonicalStoreError> {
        resolve_wallet_chain_event_stream_start(self, self.cursor_auth_key, start, requested_family)
    }
}

pub(super) fn wallet_chain_event_history(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    request: ChainEventHistoryRequest<'_>,
) -> Result<Vec<ChainEventEnvelope>, CanonicalStoreError> {
    let current_event_sequence = store.serving_ready_evidence().visible_event_sequence;
    let read_options =
        store.serving_read_options(super::settled_segments::store_access::cached_read_options());
    let oldest_retained_sequence = if store.serving_visible_event_sequence_limit().is_some() {
        canonical_event_retention_floor_for_logical_epoch_opt(
            &store.serving_open().db,
            &read_options,
            current_event_sequence,
        )?
    } else {
        canonical_event_retention_floor_from_db_opt(
            &store.serving_open().db,
            &read_options,
            current_event_sequence,
        )?
    };
    let Some(cursor) = request.from_cursor else {
        return retained_wallet_events(
            store,
            cursor_auth_key,
            oldest_retained_sequence,
            request.family,
            request.max_events,
        );
    };
    let payload = decode_wallet_event_cursor(store, cursor_auth_key, cursor)?;
    if payload.event_sequence == 0 || payload.event_sequence > current_event_sequence {
        return Err(CanonicalStoreError::CanonicalEventCursorMalformed {
            reason: "cursor sequence is outside canonical history",
        });
    }
    let cursor_epoch = check_cursor_history(store, &payload)?;
    let start_sequence = payload.event_sequence.checked_add(1).ok_or(
        CanonicalStoreError::CanonicalEventCursorMalformed {
            reason: "cursor sequence cannot advance",
        },
    )?;
    let expired = || CanonicalStoreError::CanonicalEventCursorExpired {
        event_sequence: payload.event_sequence,
        oldest_retained_sequence,
    };
    let tip = payload.locator.tip();
    if payload.family == ChainEventStreamFamily::Settled && !anchor_is_canonical(store, tip)? {
        return Err(expired());
    }
    if start_sequence >= oldest_retained_sequence {
        return retained_wallet_events(
            store,
            cursor_auth_key,
            start_sequence,
            payload.family,
            request.max_events,
        );
    }
    if payload.family == ChainEventStreamFamily::Settled || anchor_is_canonical(store, tip)? {
        return Err(expired());
    }
    for &anchor in &payload.locator.entries()[1..] {
        if anchor_is_canonical(store, anchor)? {
            let reorg = synthesize_wallet_reorg(
                (store, cursor_auth_key),
                &payload,
                cursor_epoch,
                anchor,
                oldest_retained_sequence,
            )?;
            return Ok(vec![reorg]);
        }
    }
    Err(expired())
}

fn retained_wallet_events(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    start_sequence: u64,
    family: ChainEventStreamFamily,
    max_events: NonZeroU32,
) -> Result<Vec<ChainEventEnvelope>, CanonicalStoreError> {
    let ctx = store.serving_context();
    let read_options =
        store.serving_read_options(super::settled_segments::store_access::cached_read_options());
    let current_event_sequence = store.serving_ready_evidence().visible_event_sequence;
    let mut envelopes = Vec::new();
    let mut last_scanned = None;
    for sequence in start_sequence..=current_event_sequence {
        ctx.check_snapshot_expired()?;
        let event =
            read_retained_event_from_db_opt(&store.serving_open().db, &read_options, sequence)?;
        last_scanned = Some((sequence, event.resulting_epoch_id()));
        if let Some(envelope) = wallet_event_envelope(store, cursor_auth_key, event, family)? {
            envelopes.push(envelope);
            if envelopes.len() == max_events.get() as usize {
                break;
            }
        }
    }
    if envelopes.is_empty()
        && let Some((event_sequence, epoch_id)) = last_scanned
    {
        // Every scanned transition left the family unchanged. Moving the
        // cursor past them keeps a quiet stream from expiring with
        // nothing missed and from reading them again on every poll.
        let chain_epoch = read_chain_epoch_at(store, epoch_id)?;
        envelopes.push(ChainEventEnvelope::new(
            mint_wallet_event_cursor(store, cursor_auth_key, chain_epoch, family, event_sequence)?,
            event_sequence,
            chain_epoch,
            chain_epoch.settled_tip_height,
            ChainEvent::CursorAdvanced,
        ));
    }
    Ok(envelopes)
}

pub(super) fn wallet_chain_event_resume_point(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    family: ChainEventStreamFamily,
) -> Result<ChainEventsResumePoint, CanonicalStoreError> {
    let (chain_epoch, resume_cursor) = head_wallet_event_cursor(store, cursor_auth_key, family)?;
    let store_lineage_id = StoreLineageId::from_cursor_auth_key(cursor_auth_key).map_err(|_| {
        CanonicalStoreError::CanonicalEventCursorMalformed {
            reason: "cursor authentication failed",
        }
    })?;
    Ok(ChainEventsResumePoint {
        chain_epoch,
        through_block: chain_event_family_tip(chain_epoch, family),
        resume_cursor,
        store_lineage_id,
    })
}

fn head_wallet_event_cursor(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    family: ChainEventStreamFamily,
) -> Result<(ChainEpoch, StreamCursorTokenV1), CanonicalStoreError> {
    let chain_epoch = read_chain_epoch(store)?;
    let cursor = mint_wallet_event_cursor(
        store,
        cursor_auth_key,
        chain_epoch,
        family,
        store.serving_ready_evidence().visible_event_sequence,
    )?;
    Ok((chain_epoch, cursor))
}

fn decode_wallet_event_cursor(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    cursor: &StreamCursorTokenV1,
) -> Result<ChainEventCursorPayload, CanonicalStoreError> {
    cursor
        .decode_chain_event(store.serving_network(), cursor_auth_key)
        .map_err(|error| {
            if matches!(error, StreamCursorError::StoreLineageMismatch) {
                CanonicalStoreError::CanonicalEventCursorStoreReplaced {
                    reason: "cursor was issued by another store lineage",
                }
            } else {
                CanonicalStoreError::CanonicalEventCursorMalformed {
                    reason: "cursor token failed validation",
                }
            }
        })
}

fn check_cursor_history(
    store: &impl CanonicalServingRead,
    payload: &ChainEventCursorPayload,
) -> Result<ChainEpoch, CanonicalStoreError> {
    let chain_epoch = read_chain_epoch_at(store, ChainEpochId::new(payload.event_sequence))
        .map_err(|error| {
            if matches!(error, CanonicalStoreError::CanonicalEpochNotRetained { .. }) {
                CanonicalStoreError::ArtifactCorrupt {
                    family: ArtifactFamily::BlockHeader,
                    reason: format!("chain event {} has no chain epoch", payload.event_sequence),
                }
            } else {
                error
            }
        })?;
    let tip = chain_event_family_tip(chain_epoch, payload.family);
    if payload.locator.tip()
        != (ChainEventCursorAnchor {
            height: tip.height,
            hash: tip.hash,
        })
    {
        return Err(CanonicalStoreError::CanonicalEventCursorStoreReplaced {
            reason: "cursor tip does not match its historical chain epoch",
        });
    }
    Ok(chain_epoch)
}

pub(super) fn resolve_wallet_chain_event_stream_start(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    start: &EventStreamStartPosition,
    requested_family: ChainEventStreamFamily,
) -> Result<ChainEventStreamResume, CanonicalStoreError> {
    match start {
        EventStreamStartPosition::AfterCursor(cursor) => {
            let payload = decode_wallet_event_cursor(store, cursor_auth_key, cursor)?;
            if requested_family != ChainEventStreamFamily::Visible
                && requested_family != payload.family
            {
                return Err(CanonicalStoreError::CanonicalEventCursorMalformed {
                    reason: "request family does not match the cursor's encoded family",
                });
            }
            Ok(ChainEventStreamResume {
                cursor: Some(cursor.clone()),
                family: payload.family,
            })
        }
        EventStreamStartPosition::EarliestRetained => Ok(ChainEventStreamResume {
            cursor: None,
            family: requested_family,
        }),
        EventStreamStartPosition::LiveTail => {
            let event_sequence = store.serving_ready_evidence().visible_event_sequence;
            if event_sequence == 0 {
                return Ok(ChainEventStreamResume {
                    cursor: None,
                    family: requested_family,
                });
            }
            let (_, cursor) = head_wallet_event_cursor(store, cursor_auth_key, requested_family)?;
            Ok(ChainEventStreamResume {
                cursor: Some(cursor),
                family: requested_family,
            })
        }
    }
}

fn anchor_is_canonical(
    store: &impl CanonicalServingRead,
    anchor: ChainEventCursorAnchor,
) -> Result<bool, CanonicalStoreError> {
    Ok(read_block_header_at(store, anchor.height)?
        .is_some_and(|header| header.block_hash == anchor.hash))
}

fn synthesize_wallet_reorg<S: CanonicalServingRead>(
    (store, cursor_auth_key): (&S, [u8; 32]),
    payload: &ChainEventCursorPayload,
    reverted_epoch: ChainEpoch,
    mut fork_point: ChainEventCursorAnchor,
    oldest_retained_sequence: u64,
) -> Result<ChainEventEnvelope, CanonicalStoreError> {
    let expired = || CanonicalStoreError::CanonicalEventCursorExpired {
        event_sequence: payload.event_sequence,
        oldest_retained_sequence,
    };
    if fork_point.height < reverted_epoch.settled_tip_height {
        let settled_tip = ChainEventCursorAnchor {
            height: reverted_epoch.settled_tip_height,
            hash: reverted_epoch.settled_tip_hash,
        };
        if !anchor_is_canonical(store, settled_tip)? {
            return Err(expired());
        }
        fork_point = settled_tip;
    }
    let reverted_start = fork_point.height.next().ok_or_else(expired)?;
    let current_epoch = read_chain_epoch(store)?;
    if current_epoch.visible_tip_height < reverted_start {
        return Err(expired());
    }
    let current_sequence = store.serving_ready_evidence().visible_event_sequence;
    let cursor = mint_wallet_event_cursor(
        store,
        cursor_auth_key,
        current_epoch,
        payload.family,
        current_sequence,
    )?;
    let event = ChainEvent::ChainReorged {
        reverted: ChainRangeReverted::new(
            reverted_epoch,
            BlockHeightRange::inclusive(reverted_start, payload.locator.tip().height),
        ),
        committed: ChainEpochCommitted::new(
            current_epoch,
            BlockHeightRange::inclusive(reverted_start, current_epoch.visible_tip_height),
        ),
    };
    Ok(ChainEventEnvelope::new(
        cursor,
        current_sequence,
        current_epoch,
        current_epoch.settled_tip_height,
        event,
    ))
}

fn wallet_event_envelope(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    event: CanonicalRetainedEvent,
    family: ChainEventStreamFamily,
) -> Result<Option<ChainEventEnvelope>, CanonicalStoreError> {
    let chain_epoch = read_chain_epoch_at(store, event.resulting_epoch_id())?;
    let wallet_event = match family {
        ChainEventStreamFamily::Visible => {
            let reverted_epoch = match event.kind() {
                CanonicalEventKind::Committed => None,
                CanonicalEventKind::Reorged => event
                    .previous_epoch_id()
                    .map(|id| read_chain_epoch_at(store, id))
                    .transpose()?,
            };
            ChainEvent::from_canonical_retained(event, chain_epoch, reverted_epoch)?
        }
        ChainEventStreamFamily::Settled => {
            let start = match event.previous_epoch_id() {
                Some(id) => read_chain_epoch_at(store, id)?.settled_tip_height.next(),
                None => Some(event.committed_range().start),
            };
            let Some(start) = start.filter(|height| *height <= chain_epoch.settled_tip_height)
            else {
                return Ok(None);
            };
            ChainEvent::ChainCommitted {
                committed: ChainEpochCommitted::new(
                    chain_epoch,
                    BlockHeightRange::inclusive(start, chain_epoch.settled_tip_height),
                ),
            }
        }
    };
    let event_sequence = event.cursor().event_sequence();
    let cursor =
        mint_wallet_event_cursor(store, cursor_auth_key, chain_epoch, family, event_sequence)?;
    Ok(Some(ChainEventEnvelope::new(
        cursor,
        event_sequence,
        chain_epoch,
        chain_epoch.settled_tip_height,
        wallet_event,
    )))
}

fn mint_wallet_event_cursor(
    store: &impl CanonicalServingRead,
    cursor_auth_key: [u8; 32],
    chain_epoch: ChainEpoch,
    family: ChainEventStreamFamily,
    event_sequence: u64,
) -> Result<StreamCursorTokenV1, CanonicalStoreError> {
    let tip = match family {
        ChainEventStreamFamily::Visible => ChainEventCursorAnchor {
            height: chain_epoch.visible_tip_height,
            hash: chain_epoch.visible_tip_hash,
        },
        ChainEventStreamFamily::Settled => ChainEventCursorAnchor {
            height: chain_epoch.settled_tip_height,
            hash: chain_epoch.settled_tip_hash,
        },
    };
    let mut entries = vec![tip];
    let ctx = store.serving_context();
    let sequence_limit = store.serving_visible_event_sequence_limit();
    for height in locator_heights(tip.height).into_iter().skip(1) {
        if family == ChainEventStreamFamily::Visible
            && let Some(hash) = first_displaced_block_hash_after_event_opt(
                &store.serving_open().db,
                event_sequence,
                height,
                ctx.snapshot,
                sequence_limit,
            )?
        {
            entries.push(ChainEventCursorAnchor { height, hash });
        } else if let Some(header) = read_block_header_at(store, height)? {
            entries.push(ChainEventCursorAnchor {
                height,
                hash: header.block_hash,
            });
        }
    }
    let locator = ChainEventLocator::new(entries).map_err(|_| {
        CanonicalStoreError::CanonicalEventCursorMalformed {
            reason: "chain-event locator is outside its bound",
        }
    })?;
    StreamCursorTokenV1::chain_event(
        chain_epoch.network,
        family,
        event_sequence,
        &locator,
        cursor_auth_key,
    )
    .map_err(|_| CanonicalStoreError::CanonicalEventCursorMalformed {
        reason: "cursor authentication failed",
    })
}

fn locator_heights(tip_height: BlockHeight) -> Vec<BlockHeight> {
    let mut heights = Vec::with_capacity(CHAIN_EVENT_LOCATOR_MAX);
    let mut current = tip_height.value();
    let mut step = 1_u32;
    loop {
        heights.push(BlockHeight::new(current));
        if heights.len() >= CHAIN_EVENT_LOCATOR_MAX || current == 0 {
            break;
        }
        current = current.saturating_sub(step);
        step = step.saturating_mul(2);
    }
    heights
}

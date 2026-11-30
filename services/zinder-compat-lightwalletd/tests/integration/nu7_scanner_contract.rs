#![allow(
    missing_docs,
    reason = "Integration test names describe the scanner contract under test."
)]

//! Compact block, tree-state, and subtree-root facts that NU7-era scanners
//! check strictly.
//!
//! librustzcash, zingolib, Slipstream, Edge, Vizor, and the ZODL SDKs verify
//! compact data against `chainMetadata`, read an empty tree string as "this
//! server does not serve the pool", and fail a whole sync pass on one wrong
//! value. Each test names the consumer contract it pins in its doc comment.
//!
//! The shared chain activates Orchard at height 20, Ironwood (NU6.3) at height
//! 60, and NU7 at height 100, and carries note commitments in every pool the
//! height activates. The Orchard and Ironwood activation blocks add no note, so
//! those pools are active with an empty tree at their activation height.

mod fixture;
mod hash_selectors;
mod raw_wire;
mod streams;
mod subtree_roots;
mod transactions;
mod tree_state;

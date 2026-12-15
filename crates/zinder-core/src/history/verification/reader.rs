//! Bounds-checked reads over untrusted proof bytes.

use thiserror::Error;

/// The bytes ended early, held trailing data, or used a noncanonical size.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("malformed history proof bytes")]
pub(super) struct Malformed;

/// A cursor that fails instead of panicking on short or oversized input.
pub(super) struct Reader<'a> {
    remaining: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(super) const fn new(bytes: &'a [u8]) -> Self {
        Self { remaining: bytes }
    }

    pub(super) fn bytes(&mut self, len: usize) -> Result<&'a [u8], Malformed> {
        let (taken, rest) = self.remaining.split_at_checked(len).ok_or(Malformed)?;
        self.remaining = rest;
        Ok(taken)
    }

    pub(super) fn array<const N: usize>(&mut self) -> Result<[u8; N], Malformed> {
        let (taken, rest) = self.remaining.split_first_chunk::<N>().ok_or(Malformed)?;
        self.remaining = rest;
        Ok(*taken)
    }

    pub(super) fn u32_le(&mut self) -> Result<u32, Malformed> {
        self.array().map(u32::from_le_bytes)
    }

    /// Reads a Bitcoin `CompactSize`, refusing any longer encoding than needed.
    pub(super) fn compact_size(&mut self) -> Result<u64, Malformed> {
        let [tag] = self.array()?;
        let (size, minimum) = match tag {
            0xfd => (u64::from(u16::from_le_bytes(self.array()?)), 0xfd),
            0xfe => (u64::from(u32::from_le_bytes(self.array()?)), 0x1_0000),
            0xff => (u64::from_le_bytes(self.array()?), 0x1_0000_0000),
            small => return Ok(u64::from(small)),
        };
        if size < minimum {
            return Err(Malformed);
        }
        Ok(size)
    }

    #[cfg(feature = "authenticated-scan")]
    pub(super) fn len_prefix(&mut self, maximum: usize) -> Result<usize, Malformed> {
        let n = usize::try_from(self.compact_size()?).map_err(|_| Malformed)?;
        (n <= maximum).then_some(n).ok_or(Malformed)
    }

    #[cfg(feature = "authenticated-scan")]
    pub(super) const fn remaining(&self) -> &'a [u8] {
        self.remaining
    }

    pub(super) fn finish(self) -> Result<(), Malformed> {
        if self.remaining.is_empty() {
            Ok(())
        } else {
            Err(Malformed)
        }
    }
}

/// Appends the shortest `CompactSize` encoding of `size`.
pub(super) fn put_compact_size(output: &mut Vec<u8>, size: u64) {
    if let Ok(small) = u8::try_from(size)
        && small < 0xfd
    {
        output.push(small);
    } else if let Ok(medium) = u16::try_from(size) {
        output.push(0xfd);
        output.extend_from_slice(&medium.to_le_bytes());
    } else if let Ok(large) = u32::try_from(size) {
        output.push(0xfe);
        output.extend_from_slice(&large.to_le_bytes());
    } else {
        output.push(0xff);
        output.extend_from_slice(&size.to_le_bytes());
    }
}

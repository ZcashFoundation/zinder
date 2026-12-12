//! Finds where gRPC messages end in a body split across transport frames.
//!
//! Each gRPC message on the wire is a 1-byte compression flag, a 4-byte
//! big-endian length, and that many bytes. A client stream counts as active
//! only when a whole message arrives, so a client that drips bytes without
//! completing a message still goes idle. A request takes a receive slot only
//! once a prefix declares a message that could cost more to decode than the
//! listener receives without one.

const PREFIX_BYTES: usize = 5;

/// Position within the gRPC message currently arriving.
#[derive(Debug, Default)]
pub(super) struct MessageBoundaries {
    prefix: [u8; PREFIX_BYTES],
    prefix_received: usize,
    payload_remaining: usize,
    largest_declared_length: usize,
    declared_compressed: bool,
}

impl MessageBoundaries {
    /// Consumes the next chunk of the body and returns the number of complete messages.
    pub(super) fn completed_messages(&mut self, mut chunk: &[u8]) -> u32 {
        let mut completed = 0_u32;
        while !chunk.is_empty() {
            if self.payload_remaining > 0 {
                let taken = self.payload_remaining.min(chunk.len());
                self.payload_remaining -= taken;
                completed = completed.saturating_add(u32::from(self.payload_remaining == 0));
                chunk = &chunk[taken..];
                continue;
            }
            let wanted = PREFIX_BYTES - self.prefix_received;
            let taken = wanted.min(chunk.len());
            let (head, rest) = chunk.split_at(taken);
            self.prefix[self.prefix_received..self.prefix_received + taken].copy_from_slice(head);
            self.prefix_received += taken;
            chunk = rest;
            if self.prefix_received == PREFIX_BYTES {
                self.prefix_received = 0;
                let [compression, length @ ..] = self.prefix;
                self.payload_remaining =
                    usize::try_from(u32::from_be_bytes(length)).unwrap_or(usize::MAX);
                self.declared_compressed |= compression != 0;
                self.largest_declared_length =
                    self.largest_declared_length.max(self.payload_remaining);
                completed = completed.saturating_add(u32::from(self.payload_remaining == 0));
            }
        }
        completed
    }

    /// The largest message length any complete prefix so far has declared,
    /// or zero before the first prefix completes.
    ///
    /// For a compressed message this is the compressed length, which does
    /// not bound the decoded size; see [`Self::declared_compressed`].
    pub(super) const fn largest_declared_length(&self) -> usize {
        self.largest_declared_length
    }

    /// Whether any complete prefix so far has declared a compressed message,
    /// which may expand up to the decoding limit.
    pub(super) const fn declared_compressed(&self) -> bool {
        self.declared_compressed
    }
}

#[cfg(test)]
mod tests {
    use eyre::{Result, eyre};

    use super::MessageBoundaries;

    fn message(payload: &[u8]) -> Result<Vec<u8>> {
        let mut framed = vec![0];
        framed.extend_from_slice(&u32::try_from(payload.len())?.to_be_bytes());
        framed.extend_from_slice(payload);
        Ok(framed)
    }

    #[test]
    fn a_whole_message_in_one_chunk_completes() -> Result<()> {
        let mut boundaries = MessageBoundaries::default();
        assert_eq!(boundaries.completed_messages(&message(b"hello")?), 1);
        Ok(())
    }

    #[test]
    fn an_empty_message_completes_at_its_prefix() -> Result<()> {
        let mut boundaries = MessageBoundaries::default();
        assert_eq!(boundaries.completed_messages(&message(b"")?), 1);
        Ok(())
    }

    #[test]
    fn a_message_split_byte_by_byte_completes_only_at_its_last_byte() -> Result<()> {
        let framed = message(b"abc")?;
        let (last, earlier) = framed
            .split_last()
            .ok_or_else(|| eyre!("a framed message is never empty"))?;
        let mut boundaries = MessageBoundaries::default();
        for byte in earlier {
            assert_eq!(boundaries.completed_messages(std::slice::from_ref(byte)), 0);
        }
        assert_eq!(boundaries.completed_messages(std::slice::from_ref(last)), 1);
        Ok(())
    }

    #[test]
    fn a_chunk_ending_one_message_and_starting_another_completes() -> Result<()> {
        let mut stream = message(b"first")?;
        stream.extend(message(b"second")?);
        let (head, tail) = stream.split_at(8);
        let mut boundaries = MessageBoundaries::default();
        assert_eq!(boundaries.completed_messages(head), 0);
        assert_eq!(boundaries.completed_messages(tail), 2);
        assert_eq!(boundaries.completed_messages(&[0, 0, 0]), 0);
        Ok(())
    }

    #[test]
    fn the_declared_length_is_known_only_once_its_prefix_completes() -> Result<()> {
        let framed = message(&[7; 300])?;
        let mut boundaries = MessageBoundaries::default();
        boundaries.completed_messages(&framed[..4]);
        assert_eq!(boundaries.largest_declared_length(), 0);
        boundaries.completed_messages(&framed[4..5]);
        assert_eq!(boundaries.largest_declared_length(), 300);
        Ok(())
    }

    #[test]
    fn the_largest_declared_length_survives_a_smaller_message_after_it() -> Result<()> {
        let mut stream = message(&[1; 40])?;
        stream.extend(message(b"x")?);
        let mut boundaries = MessageBoundaries::default();
        assert_eq!(boundaries.completed_messages(&stream), 2);
        assert_eq!(boundaries.largest_declared_length(), 40);
        Ok(())
    }

    #[test]
    fn a_compressed_message_is_flagged_apart_from_its_length() {
        let mut boundaries = MessageBoundaries::default();
        boundaries.completed_messages(&[0, 0, 0, 0, 9]);
        assert!(!boundaries.declared_compressed());
        boundaries.completed_messages(&[0; 9]);
        boundaries.completed_messages(&[1, 0, 0, 0, 3]);
        assert!(boundaries.declared_compressed());
        assert_eq!(boundaries.largest_declared_length(), 9);
    }

    #[test]
    fn a_prefix_announcing_a_payload_does_not_complete() {
        let mut boundaries = MessageBoundaries::default();
        assert_eq!(
            boundaries.completed_messages(&[0, 0, 0, 0, 100, 1, 2, 3]),
            0
        );
    }
}

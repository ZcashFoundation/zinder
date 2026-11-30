//! A client-side tap on the HTTP/2 frames a server sends, so a test can show
//! what the server did on the wire instead of inferring it from a client
//! library's behavior.
//!
//! [`TappedConnection`] wraps the client's byte stream and counts, without
//! changing a byte, the `PING` acknowledgements and `GOAWAY` frames the server
//! sends. A client whose pings the server ignores or answers with `GOAWAY`
//! shows that in the [`ServerFrameTally`] beside the library's own result.

use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const FRAME_HEADER_LEN: usize = 9;
const PING_FRAME: u8 = 0x6;
const GOAWAY_FRAME: u8 = 0x7;
const ACK_FLAG: u8 = 0x1;
/// A `GOAWAY` payload is a 4-byte last stream id, then a 4-byte error code.
const GOAWAY_ERROR_CODE_OFFSET: usize = 4;

#[derive(Debug, Default)]
struct FrameCounts {
    ping_acks: usize,
    goaway_error_codes: Vec<u32>,
}

/// What a [`TappedConnection`] has seen the server send so far.
#[derive(Clone, Debug, Default)]
pub struct ServerFrameTally {
    counts: Arc<Mutex<FrameCounts>>,
}

impl ServerFrameTally {
    /// The number of `PING` frames with the `ACK` flag the server has sent.
    ///
    /// Only a client that sent a `PING` is acknowledged this way, so the count
    /// is the number of client pings the server answered.
    #[must_use]
    pub fn ping_acks(&self) -> usize {
        self.counts.lock().ping_acks
    }

    /// The error code of every `GOAWAY` frame the server has sent, in order.
    #[must_use]
    pub fn goaway_error_codes(&self) -> Vec<u32> {
        self.counts.lock().goaway_error_codes.clone()
    }
}

/// Reads HTTP/2 frames out of a byte stream that arrives in arbitrary pieces.
#[derive(Debug, Default)]
struct FrameScanner {
    header: [u8; FRAME_HEADER_LEN],
    header_len: usize,
    payload_seen: usize,
    goaway_error_code: [u8; 4],
}

impl FrameScanner {
    fn scan(&mut self, bytes: &[u8], counts: &mut FrameCounts) {
        for &byte in bytes {
            self.push(byte, counts);
        }
    }

    fn push(&mut self, byte: u8, counts: &mut FrameCounts) {
        if self.header_len < FRAME_HEADER_LEN {
            if let Some(slot) = self.header.get_mut(self.header_len) {
                *slot = byte;
            }
            self.header_len += 1;
            if self.header_len < FRAME_HEADER_LEN {
                return;
            }
        } else {
            let code_index = self.payload_seen.checked_sub(GOAWAY_ERROR_CODE_OFFSET);
            if self.kind() == GOAWAY_FRAME
                && let Some(slot) =
                    code_index.and_then(|index| self.goaway_error_code.get_mut(index))
            {
                *slot = byte;
            }
            self.payload_seen += 1;
        }
        if self.payload_seen >= self.payload_len() {
            self.end_frame(counts);
        }
    }

    const fn kind(&self) -> u8 {
        let [_, _, _, kind, ..] = self.header;
        kind
    }

    fn payload_len(&self) -> usize {
        let [length_high, length_middle, length_low, ..] = self.header;
        let length = u32::from_be_bytes([0, length_high, length_middle, length_low]);
        usize::try_from(length).unwrap_or(usize::MAX)
    }

    fn end_frame(&mut self, counts: &mut FrameCounts) {
        let [_, _, _, kind, flags, ..] = self.header;
        if kind == PING_FRAME && flags & ACK_FLAG != 0 {
            counts.ping_acks += 1;
        } else if kind == GOAWAY_FRAME {
            counts
                .goaway_error_codes
                .push(u32::from_be_bytes(self.goaway_error_code));
        }
        self.header_len = 0;
        self.payload_seen = 0;
        self.goaway_error_code = [0; 4];
    }
}

/// A client connection that tallies the HTTP/2 frames the server sends.
///
/// It passes every read and write through to the wrapped stream.
#[derive(Debug)]
pub struct TappedConnection<T> {
    inner: T,
    scanner: FrameScanner,
    tally: ServerFrameTally,
}

impl<T> TappedConnection<T> {
    /// Wraps `inner`, a connection to an HTTP/2 server whose first bytes read
    /// are its first frame, and returns the tally the tap fills in.
    #[must_use]
    pub fn new(inner: T) -> (Self, ServerFrameTally) {
        let tally = ServerFrameTally::default();
        let connection = Self {
            inner,
            scanner: FrameScanner::default(),
            tally: tally.clone(),
        };
        (connection, tally)
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for TappedConnection<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let already_filled = buffer.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(context, buffer);
        if matches!(polled, Poll::Ready(Ok(()))) {
            let received = buffer.filled().get(already_filled..).unwrap_or_default();
            let counts = Arc::clone(&self.tally.counts);
            self.scanner.scan(received, &mut counts.lock());
        }
        polled
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for TappedConnection<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(context, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(context)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
        let length = u32::try_from(payload.len())
            .unwrap_or_default()
            .to_be_bytes();
        let mut bytes = vec![length[1], length[2], length[3], kind, flags, 0, 0, 0, 0];
        bytes.extend_from_slice(payload);
        bytes
    }

    fn scan_in_pieces(bytes: &[u8], piece_len: usize) -> FrameCounts {
        let mut scanner = FrameScanner::default();
        let mut counts = FrameCounts::default();
        for piece in bytes.chunks(piece_len) {
            scanner.scan(piece, &mut counts);
        }
        counts
    }

    fn server_traffic() -> Vec<u8> {
        let mut bytes = frame(0x4, 0, &[]);
        bytes.extend(frame(PING_FRAME, 0, &[1; 8]));
        bytes.extend(frame(PING_FRAME, ACK_FLAG, &[2; 8]));
        bytes.extend(frame(0x0, 0, &[9; 40]));
        bytes.extend(frame(PING_FRAME, ACK_FLAG, &[3; 8]));
        let mut goaway = 7_u32.to_be_bytes().to_vec();
        goaway.extend_from_slice(&0xb_u32.to_be_bytes());
        goaway.extend_from_slice(b"too_many_pings");
        bytes.extend(frame(GOAWAY_FRAME, 0, &goaway));
        bytes
    }

    #[test]
    fn counts_ping_acks_and_goaway_codes_however_the_bytes_arrive() {
        for piece_len in [1, 2, 7, 9, 10, 64, 4096] {
            let counts = scan_in_pieces(&server_traffic(), piece_len);
            assert_eq!(counts.ping_acks, 2, "piece length {piece_len}");
            assert_eq!(counts.goaway_error_codes, [0xb], "piece length {piece_len}");
        }
    }

    #[test]
    fn a_server_ping_without_the_ack_flag_is_not_an_acknowledgement() {
        let counts = scan_in_pieces(&frame(PING_FRAME, 0, &[1; 8]), 3);
        assert_eq!(counts.ping_acks, 0);
        assert_eq!(counts.goaway_error_codes, Vec::<u32>::new());
    }
}

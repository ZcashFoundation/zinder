//! Shared thread-local `zstd` bulk decompression and compression contexts.
//!
//! Allocating a fresh `ZSTD_DCtx` or `ZSTD_CCtx` on every chunk or raw block
//! frame costs hundreds of kilobytes of setup work per call. Centralizing one
//! lazily initialized `Decompressor` and one level-keyed `Compressor` per
//! thread eliminates repeated context allocation across `zinder-segments`,
//! `zinder-store`, and `zinder-postgres` callers while falling back cleanly to
//! a transient context if ever re-entered on the same thread.

use std::{cell::RefCell, io};

use zstd::bulk::{Compressor, Decompressor};

thread_local! {
    static ZSTD_DECOMPRESSOR: RefCell<Option<Decompressor<'static>>> = const { RefCell::new(None) };
    static ZSTD_COMPRESSOR: RefCell<Option<(i32, Compressor<'static>)>> =
        const { RefCell::new(None) };
}

/// Decompresses one `zstd` frame into `destination` using the thread-local
/// [`Decompressor`], returning the exact number of bytes written.
///
/// # Errors
///
/// Returns an `io::Error` if the decompressor cannot be initialized, the
/// compressed frame is malformed, or `destination` is smaller than the
/// decompressed payload.
#[allow(
    clippy::disallowed_methods,
    reason = "centralizes the thread-local zstd Decompressor slot and reentrant fallback"
)]
pub fn decompress_to_buffer(compressed: &[u8], destination: &mut [u8]) -> io::Result<usize> {
    ZSTD_DECOMPRESSOR.with(|slot| {
        let Ok(mut slot) = slot.try_borrow_mut() else {
            return Decompressor::new()?.decompress_to_buffer(compressed, destination);
        };
        let decompressor = match slot.as_mut() {
            Some(decompressor) => decompressor,
            None => slot.insert(Decompressor::new()?),
        };
        decompressor.decompress_to_buffer(compressed, destination)
    })
}

/// Compresses `input` at `level` using the thread-local [`Compressor`].
///
/// Reuses the cached `Compressor` whenever consecutive calls on the same
/// thread request the same compression level, and re-initializes it if the
/// level changes.
///
/// # Errors
///
/// Returns an `io::Error` if the compressor cannot be initialized or
/// compression fails.
#[allow(
    clippy::disallowed_methods,
    reason = "zstd_codec is the centralized thread-local Compressor provider."
)]
pub fn compress(input: &[u8], level: i32) -> io::Result<Vec<u8>> {
    ZSTD_COMPRESSOR.with(|slot| {
        let Ok(mut slot) = slot.try_borrow_mut() else {
            return Compressor::new(level)?.compress(input);
        };
        let needs_init =
            !matches!(slot.as_ref(), Some((cached_level, _)) if *cached_level == level);
        if needs_init {
            *slot = Some((level, Compressor::new(level)?));
        }
        match slot.as_mut() {
            Some((_, compressor)) => compressor.compress(input),
            None => Compressor::new(level)?.compress(input),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thread_local_compress_and_decompress_round_trip_across_sizes_and_levels() -> io::Result<()> {
        for level in [1_i32, 3, 6] {
            for len in [0_usize, 1, 17, 4096, 65_536] {
                let payload: Vec<u8> = (0..len)
                    .map(|idx| {
                        u8::try_from((idx * 31 + level.unsigned_abs() as usize) & 0xff).unwrap_or(0)
                    })
                    .collect();
                let compressed = compress(&payload, level)?;
                let mut out = vec![0_u8; len];
                let written = decompress_to_buffer(&compressed, &mut out)?;
                assert_eq!(written, len);
                assert_eq!(out, payload);
            }
        }
        Ok(())
    }

    #[test]
    fn thread_local_decompressor_recovers_after_corrupt_input() -> io::Result<()> {
        let valid_payload = b"settled segment payload for recovery verification";
        let compressed = compress(valid_payload, 3)?;

        let mut bad_out = vec![0_u8; 64];
        assert!(decompress_to_buffer(b"not a valid zstd frame", &mut bad_out).is_err());

        let mut small_out = vec![0_u8; 4];
        assert!(decompress_to_buffer(&compressed, &mut small_out).is_err());

        let mut good_out = vec![0_u8; valid_payload.len()];
        let written = decompress_to_buffer(&compressed, &mut good_out)?;
        assert_eq!(written, valid_payload.len());
        assert_eq!(good_out, valid_payload);
        Ok(())
    }
}

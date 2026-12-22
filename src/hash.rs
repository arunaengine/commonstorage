// SPDX-License-Identifier: MIT OR Apache-2.0
//! BLAKE3 for many small pieces. It hashes a large block several times faster than the same
//! bytes in pieces, with the same result.

/// Bytes that are hashed together.
const BLOCK_BYTES: usize = 64 << 10;

#[derive(Default)]
pub(crate) struct Hasher {
    inner: blake3::Hasher,
    /// Bytes that wait for a full block.
    waiting: Vec<u8>,
}

impl Hasher {
    #[inline]
    pub(crate) fn update(&mut self, bytes: &[u8]) {
        if self.waiting.len() + bytes.len() > BLOCK_BYTES {
            self.inner.update(&self.waiting);
            self.waiting.clear();
        }
        match bytes.len() > BLOCK_BYTES {
            true => drop(self.inner.update(bytes)),
            false => self.waiting.extend_from_slice(bytes),
        }
    }

    pub(crate) fn finish(mut self) -> [u8; 32] {
        self.inner.update(&self.waiting);
        *self.inner.finalize().as_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::{BLOCK_BYTES, Hasher};

    #[test]
    fn pieces_change_nothing() {
        let bytes: Vec<u8> = (0..5 * BLOCK_BYTES).map(|at| (at % 251) as u8).collect();
        let expected = *blake3::hash(&bytes).as_bytes();
        for sizes in [
            [1, 7],
            [40, BLOCK_BYTES],
            [BLOCK_BYTES + 1, 3],
            [70_000, 65_000],
        ] {
            let (mut hasher, mut rest) = (Hasher::default(), &bytes[..]);
            for size in sizes.into_iter().cycle() {
                let (piece, later) = rest.split_at(size.min(rest.len()));
                hasher.update(piece);
                rest = later;
                if rest.is_empty() {
                    break;
                }
            }
            assert_eq!(hasher.finish(), expected, "{sizes:?}");
        }
        assert_eq!(Hasher::default().finish(), *blake3::hash(b"").as_bytes());
    }
}

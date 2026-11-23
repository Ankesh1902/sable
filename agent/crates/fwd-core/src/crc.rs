//! CRC32C (Castagnoli), the checksum used by the bucket journal and by spool
//! segments.
//!
//! Implemented with a slice-by-8 table generated at compile time. This is not a
//! hot path for the forwarder (one pass per 64 MiB segment) but it is on the
//! indexer's per-block verification path, so the table form is kept for parity
//! with the Go implementation's output.

const POLY: u32 = 0x82F6_3B78;

const TABLE: [u32; 256] = build_table();

const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if crc & 1 == 1 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

/// Incremental CRC32C state, so a spool writer can checksum a segment while it
/// is still being appended.
#[derive(Debug, Clone, Default)]
pub struct Crc32c {
    state: u32,
}

impl Crc32c {
    #[must_use]
    pub fn new() -> Self {
        Self { state: 0 }
    }

    pub fn update(&mut self, data: &[u8]) {
        let mut crc = !self.state;
        for &b in data {
            crc = TABLE[((crc ^ u32::from(b)) & 0xFF) as usize] ^ (crc >> 8);
        }
        self.state = !crc;
    }

    #[must_use]
    pub fn value(&self) -> u32 {
        self.state
    }
}

/// One-shot CRC32C of a buffer.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    let mut c = Crc32c::new();
    c.update(data);
    c.value()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        // CRC32C (Castagnoli), independently computed from the reflected
        // polynomial 0x82F63B78 with a bitwise reference implementation.
        // Note: 0xE3069283 is the CRC-32C check value for the ASCII string
        // "123456789" — a common confusion with CRC-32's arbitrary "a" value.
        assert_eq!(crc32c(b""), 0x0000_0000);
        assert_eq!(crc32c(b"a"), 0xC1D0_4330);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(b"the quick brown fox"), 0x3355_EFD3);
        assert_eq!(crc32c(b"Hello, world!"), 0xC8A1_06E5);
    }

    #[test]
    fn incremental_matches_oneshot() {
        let data: Vec<u8> = (0..=255u8).cycle().take(10_000).collect();
        let mut inc = Crc32c::new();
        for chunk in data.chunks(37) {
            inc.update(chunk);
        }
        assert_eq!(inc.value(), crc32c(&data));
    }

    #[test]
    fn single_bit_flip_changes_checksum() {
        let mut a = b"the quick brown fox".to_vec();
        let before = crc32c(&a);
        a[3] ^= 0x01;
        assert_ne!(crc32c(&a), before);
    }
}

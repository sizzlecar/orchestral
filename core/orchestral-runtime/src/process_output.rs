use std::collections::VecDeque;

pub(crate) mod cargo;

/// One bounded stream, with a cursor for incremental polls. Reading the
/// transcript does not advance the cursor, or count previously returned bytes
/// against a later poll's dropped-byte count.
#[derive(Default)]
pub(crate) struct OutputRing {
    bytes: VecDeque<u8>,
    read: usize,
    omitted: u64,
    unread_omitted: u64,
}

impl OutputRing {
    pub(crate) fn push(&mut self, byte: u8, capacity: usize) {
        if self.bytes.len() == capacity {
            self.bytes.pop_front();
            self.omitted = self.omitted.saturating_add(1);
            if self.read == 0 {
                self.unread_omitted = self.unread_omitted.saturating_add(1);
            } else {
                self.read -= 1;
            }
        }
        self.bytes.push_back(byte);
    }

    pub(crate) fn readable(&self, closed: bool) -> bool {
        readable_len(&self.bytes, closed) > self.read
    }

    pub(crate) fn drain(&mut self, closed: bool) -> (Vec<u8>, u64) {
        let end = readable_len(&self.bytes, closed).max(self.read);
        let bytes = self.bytes.range(self.read..end).copied().collect();
        self.read = end;
        (bytes, std::mem::take(&mut self.unread_omitted))
    }

    pub(crate) fn retained(&self, closed: bool) -> (Vec<u8>, u64) {
        let end = readable_len(&self.bytes, closed);
        (self.bytes.range(..end).copied().collect(), self.omitted)
    }
}

/// Hold only a valid, unfinished UTF-8 suffix for the next observation.
/// Malformed bytes and incomplete input at EOF still go through lossy decoding.
pub(super) fn readable_len(bytes: &VecDeque<u8>, closed: bool) -> usize {
    let len = bytes.len();
    if closed || bytes.back().is_none_or(u8::is_ascii) {
        return len;
    }
    // The longest incomplete scalar has three bytes. Inspect just this
    // suffix, including when the ring buffer wraps or earlier bytes are bad.
    let mut suffix = [0_u8; 3];
    for (i, byte) in bytes.iter().rev().take(3).enumerate() {
        suffix[2 - i] = *byte;
        if byte & 0xc0 != 0x80 {
            if std::str::from_utf8(&suffix[2 - i..]).is_err_and(|e| e.error_len().is_none()) {
                return len - i - 1;
            }
            break;
        }
    }
    len
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifetime_eviction_and_unread_loss_have_independent_counts() {
        let mut stream = OutputRing::default();
        for byte in b"first" {
            stream.push(*byte, 5);
        }
        assert_eq!(stream.drain(false), (b"first".to_vec(), 0));
        for byte in b"two" {
            stream.push(*byte, 5);
        }
        assert_eq!(stream.retained(false), (b"sttwo".to_vec(), 3));
        assert_eq!(stream.drain(false), (b"two".to_vec(), 0));
        for byte in b"fourth" {
            stream.push(*byte, 5);
        }
        assert_eq!(stream.retained(true), (b"ourth".to_vec(), 9));
        assert_eq!(stream.drain(true), (b"ourth".to_vec(), 1));
        assert_eq!(stream.drain(true), (vec![], 0));
    }

    #[test]
    fn only_an_unfinished_scalar_is_deferred_until_more_data_or_eof() {
        for ch in ["a", "ø", "错", "😀"] {
            for split in 0..=ch.len() {
                let mut bytes = VecDeque::from([0xff, b'x']);
                bytes.extend(&ch.as_bytes()[..split]);
                let expected = if split == ch.len() { bytes.len() } else { 2 };
                assert_eq!(readable_len(&bytes, false), expected);
                assert_eq!(readable_len(&bytes, true), bytes.len());
            }
        }
        for invalid in [&[0x80][..], &[0xc1], &[0xe0, 0x80], &[0xf4, 0x90], &[0xf5]] {
            assert_eq!(readable_len(&invalid.to_vec().into(), false), invalid.len());
        }
    }
}

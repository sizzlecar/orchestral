use std::collections::VecDeque;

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

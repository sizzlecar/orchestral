use bytes::{Buf, Bytes};
use futures_util::StreamExt;

use tokio_util::sync::CancellationToken;

use super::{
    cancelled_error, map_transport_error, HttpByteStream, ModelError, MAX_SSE_FRAME_BYTES,
};

#[derive(Default)]
pub(super) struct SseDecoder {
    chunk: Bytes,
    line: Vec<u8>,
    data: Option<String>,
    eof: bool,
}

impl SseDecoder {
    // HTTP chunk boundaries are unrelated to SSE events. Retain the unread tail
    // and only decode another frame once the previous events have been drained.
    pub(super) async fn next_frame(
        &mut self,
        bytes: &mut HttpByteStream,
        cancellation: &CancellationToken,
    ) -> Result<Option<String>, ModelError> {
        if cancellation.is_cancelled() {
            return Err(cancelled_error());
        }
        loop {
            if self.chunk.is_empty() {
                if self.eof {
                    return Ok(None);
                }
                let next = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(cancelled_error()),
                    chunk = bytes.next() => chunk,
                };
                self.chunk = match next {
                    Some(result) => result.map_err(map_transport_error)?,
                    None => {
                        // Flush a final unterminated line and event at EOF.
                        self.eof = true;
                        Bytes::from_static(b"\n\n")
                    }
                };
            }
            let len = self
                .chunk
                .iter()
                .position(|&b| b == b'\n')
                .unwrap_or(self.chunk.len());
            if self.line.len() + len > MAX_SSE_FRAME_BYTES {
                return Err(ModelError::protocol(
                    "OpenAI SSE frame exceeds the Host limit",
                ));
            }
            self.line.extend_from_slice(&self.chunk[..len]);
            self.chunk.advance(len);
            if self.chunk.is_empty() {
                continue;
            }
            self.chunk.advance(1);
            let frame = self.process_line()?;
            self.line.clear();
            if frame.is_some() {
                return Ok(frame);
            }
        }
    }

    fn process_line(&mut self) -> Result<Option<String>, ModelError> {
        let line = self.line.strip_suffix(b"\r").unwrap_or(&self.line);
        let line = std::str::from_utf8(line)
            .map_err(|error| ModelError::protocol(format!("OpenAI SSE is not UTF-8: {error}")))?;
        if line.is_empty() {
            return Ok(self.data.take());
        }
        if let Some(data) = line.strip_prefix("data:") {
            let data = data.strip_prefix(' ').unwrap_or(data);
            let separator = self.data.is_some();
            let frame = self.data.get_or_insert_with(String::new);
            if frame.len() + usize::from(separator) + data.len() > MAX_SSE_FRAME_BYTES {
                return Err(ModelError::protocol(
                    "OpenAI SSE data exceeds the Host limit",
                ));
            }
            if separator {
                frame.push('\n');
            }
            frame.push_str(data);
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream;

    #[tokio::test]
    async fn byte_limits_apply_to_individual_lines_and_joined_data_not_the_http_chunk() {
        let cancellation = CancellationToken::new();
        let part = "a".repeat(MAX_SSE_FRAME_BYTES / 2);
        let mut input =
            stream::iter([Ok(Bytes::from(format!("data: {part}\n\ndata: {part}\n\n")))]).boxed();
        let mut decoder = SseDecoder::default();
        for _ in 0..2 {
            assert_eq!(
                decoder
                    .next_frame(&mut input, &cancellation)
                    .await
                    .unwrap()
                    .as_deref(),
                Some(part.as_str())
            );
        }
        assert!(decoder
            .next_frame(&mut input, &cancellation)
            .await
            .unwrap()
            .is_none());

        for separator in ["", "\ndata: "] {
            let mut input = stream::iter([
                Ok(Bytes::from(format!("data: {part}"))),
                Ok(Bytes::from(format!("{separator}{part}\n\n"))),
            ])
            .boxed();
            let mut decoder = SseDecoder::default();
            let error = decoder
                .next_frame(&mut input, &cancellation)
                .await
                .unwrap_err();
            assert!(error.message.contains("exceeds the Host limit"));
        }
    }
}

use std::collections::VecDeque;
use std::io::Write;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::{Failure, MAX_DIAGNOSTIC_BYTES, MAX_LINE_BYTES};

struct BoundedWriter(Vec<u8>);

impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_LINE_BYTES.saturating_sub(self.0.len()) {
            return Err(std::io::Error::other("protocol frame exceeds byte limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(crate) fn encode(value: &impl Serialize) -> Result<Vec<u8>, Failure> {
    let mut writer = BoundedWriter(Vec::new());
    serde_json::to_writer(&mut writer, value)
        .map_err(|_| Failure::Capacity("outbound protocol frame"))?;
    writer.0.push(b'\n');
    Ok(writer.0)
}

#[derive(Default)]
pub(crate) struct DiagnosticBuffer {
    bytes: VecDeque<u8>,
    discarded: u64,
}

impl DiagnosticBuffer {
    fn append(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.bytes.len() == MAX_DIAGNOSTIC_BYTES {
                self.bytes.pop_front();
                self.discarded = self.discarded.saturating_add(1);
            }
            self.bytes.push_back(byte);
        }
    }

    pub(crate) fn snapshot(&self) -> crate::Diagnostics {
        crate::Diagnostics {
            bytes: self.bytes.iter().copied().collect(),
            discarded_bytes: self.discarded,
        }
    }
}

pub(crate) async fn drain_diagnostics(
    mut reader: impl AsyncRead + Unpin,
    diagnostics: Arc<Mutex<DiagnosticBuffer>>,
) -> Result<(), Failure> {
    let mut buffer = [0; 4096];
    loop {
        let n = reader
            .read(&mut buffer)
            .await
            .map_err(|error| Failure::Io {
                stream: "stderr",
                kind: error.kind(),
            })?;
        if n == 0 {
            return Ok(());
        }
        diagnostics
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .append(&buffer[..n]);
    }
}

pub(crate) async fn bounded_read(
    reader: impl AsyncRead + Unpin,
    limit: usize,
) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    reader
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(|error| Failure::Io {
            stream: "version",
            kind: error.kind(),
        })?;
    if bytes.len() > limit {
        return Err(Failure::Capacity("version output"));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoding_counts_escaped_bytes_and_diagnostics_keep_only_the_tail() {
        // Each NUL uses six JSON bytes; the surrounding quotes use two.
        let max_nuls = (MAX_LINE_BYTES - 2) / 6;
        let encoded = encode(&"\0".repeat(max_nuls)).unwrap();
        assert_eq!(encoded.len(), max_nuls * 6 + 2 + 1);
        assert_eq!(encoded.last(), Some(&b'\n'));
        assert_eq!(
            encode(&"\0".repeat(max_nuls + 1)),
            Err(Failure::Capacity("outbound protocol frame"))
        );

        // The inclusive limit counts JSON bytes, not the appended newline.
        for json_bytes in [MAX_LINE_BYTES - 1, MAX_LINE_BYTES] {
            let nuls = (json_bytes - 2) / 6;
            let mut text = "\0".repeat(nuls);
            text.push_str(&"x".repeat(json_bytes - 2 - nuls * 6));
            let encoded = encode(&text).unwrap();
            assert_eq!(encoded.len(), json_bytes + 1);
            assert_eq!(encoded.last(), Some(&b'\n'));
            assert_eq!(
                serde_json::from_slice::<String>(&encoded[..json_bytes]).unwrap(),
                text
            );
            if json_bytes == MAX_LINE_BYTES {
                text.push('x');
                assert_eq!(
                    encode(&text),
                    Err(Failure::Capacity("outbound protocol frame"))
                );
            }
        }

        let mut buffer = DiagnosticBuffer::default();
        buffer.append(&vec![b'a'; MAX_DIAGNOSTIC_BYTES]);
        buffer.append(b"tail");
        let snapshot = buffer.snapshot();
        assert_eq!(snapshot.bytes.len(), MAX_DIAGNOSTIC_BYTES);
        assert!(snapshot.bytes.ends_with(b"tail"));
        assert_eq!(snapshot.discarded_bytes, 4);
    }
}

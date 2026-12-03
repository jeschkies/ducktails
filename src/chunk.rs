//! Decoding Loki's chunks.
//!
//! An index ref names an object in storage; this turns that object's bytes into
//! rows. The format is Loki's, read off `chunkenc/memchunk.go` and checked
//! against a chunk this engine did not write — see the tests.
//!
//! Two envelopes, one inside the other:
//!
//! ```text
//! [BE32 metadata length, counting itself][snappy-framed JSON][BE32 data length]
//! [BE32 magic 0x012EE56A][format][encoding]
//!   [structured metadata section]        (format 4+)
//!   [block][block]…                      each compressed on its own
//!   [block index]                        at `metas offset`, from the trailer
//! [BE64 metadata length][BE64 metadata offset]   (format 4+)
//! [BE64 index length]                            (format 4+)
//! [BE64 index offset]
//! ```
//!
//! The trailer is read backwards, the index gives each block's extent, and each
//! block decompresses to a run of entries.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, RecordBatch, StringViewBuilder, TimestampNanosecondBuilder,
};
use datafusion::arrow::buffer::Buffer;
use datafusion::error::{DataFusionError, Result};

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::table::{LINE, TIMESTAMP};

/// What a chunk carries, which is only ever these two: the stream's labels live
/// in the index, not in the chunk, so a catalog adds them above this.
pub fn chunk_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(
            TIMESTAMP,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new(LINE, DataType::Utf8View, false),
    ]))
}

/// `0x012EE56A`, the first four bytes of every chunk.
const MAGIC: u32 = 0x012E_E56A;

/// Loki's compression codecs, by the byte the header carries.
///
/// Gzip is what an ingester writes by default and snappy is what Loki's own
/// benchmark corpus is written with; `none` costs nothing. The rest name
/// themselves in the error rather than pretending — which is how the snappy case
/// was found, by a corpus that used it.
fn decompress(encoding: u8, block: &[u8]) -> Result<Vec<u8>> {
    use std::io::Read as _;

    match encoding {
        0 => Ok(block.to_vec()),
        1 => {
            let mut out = Vec::new();
            flate2::read::GzDecoder::new(block)
                .read_to_end(&mut out)
                .map_err(|e| broken(format!("inflating a block: {e}")))?;
            Ok(out)
        }
        // Framed snappy, as Go's `snappy.NewReader` writes — the same format the
        // object's own header is in.
        4 => {
            let mut out = Vec::new();
            snap::read::FrameDecoder::new(block)
                .read_to_end(&mut out)
                .map_err(|e| broken(format!("un-snappying a block: {e}")))?;
            Ok(out)
        }
        other => Err(DataFusionError::NotImplemented(format!(
            "chunk encoding {}: ducktails reads none, gzip and snappy",
            match other {
                2 => "dumb",
                3 => "lz4-64k",
                5 => "lz4-256k",
                6 => "lz4-1M",
                7 => "lz4-4M",
                8 => "flate",
                9 => "zstd",
                _ => "unknown",
            }
        ))),
    }
}

/// One block's extent within the chunk, as the index describes it.
#[derive(Debug, PartialEq, Eq)]
struct Block {
    entries: usize,
    offset: usize,
    length: usize,
}

/// A cursor that reads the encodings Loki writes: big-endian fixed widths and
/// Go's varints.
struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len());
        match end {
            Some(end) => {
                let taken = &self.bytes[self.at..end];
                self.at = end;
                Ok(taken)
            }
            None => Err(broken(format!(
                "wanted {n} bytes at {} of {}",
                self.at,
                self.bytes.len()
            ))),
        }
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn be32(&mut self) -> Result<u32> {
        let bytes = self.take(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    /// Go's `binary.Uvarint`: base-128, little-endian groups, high bit set while
    /// more follow.
    fn uvarint(&mut self) -> Result<u64> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(broken("a varint longer than 64 bits"))
    }

    /// Go's `binary.Varint`: a uvarint with the sign in the low bit.
    fn varint(&mut self) -> Result<i64> {
        let value = self.uvarint()?;
        let magnitude = (value >> 1) as i64;
        Ok(match value & 1 {
            0 => magnitude,
            _ => !magnitude,
        })
    }

    fn usize(&mut self) -> Result<usize> {
        usize::try_from(self.uvarint()?).map_err(|e| broken(format!("a length that large: {e}")))
    }

    fn done(&self) -> bool {
        self.at >= self.bytes.len()
    }
}

/// A chunk object is written by something else, so a surprise in it is data we
/// cannot read rather than a bug in us.
fn broken(message: impl Into<String>) -> DataFusionError {
    DataFusionError::Execution(format!("reading a Loki chunk: {}", message.into()))
}

/// A decoded chunk: its stream's labels, and its entries.
pub struct Chunk {
    /// The labels every line in this chunk carries, from the object's own
    /// header. A `GetChunkRef` answer has fingerprints and no labels, so without
    /// these a query could say which chunks to read but not whose lines they
    /// are.
    pub labels: Labels,
    /// `timestamp` and `line`, per `chunk_schema`.
    pub entries: RecordBatch,
}

/// A stream's labels, as the chunk's header spells them.
pub type Labels = Vec<(String, String)>;

/// The JSON header Loki writes in front of a chunk.
///
/// Only `metric` is read: the rest repeats the index ref that pointed here.
#[derive(serde::Deserialize)]
struct Header {
    metric: std::collections::BTreeMap<String, String>,
}

/// Loki's name for "these are logs", which is not a label anyone asked about.
const METRIC_NAME: &str = "__name__";

/// Splits the storage envelope: a length-prefixed, snappy-framed JSON header
/// describing the stream, then the chunk itself.
fn unwrap_object(object: &[u8]) -> Result<(Labels, &[u8])> {
    let mut cursor = Cursor::new(object);
    // Counts itself, so the JSON is what remains of it.
    let metadata = cursor.be32()? as usize;
    let metadata = metadata
        .checked_sub(4)
        .ok_or_else(|| broken("a metadata length under four bytes"))?;
    let header = cursor.take(metadata)?;

    let header = snap::read::FrameDecoder::new(header);
    let header: Header = serde_json::from_reader(header)
        .map_err(|e| broken(format!("reading the chunk's header: {e}")))?;
    let labels = header
        .metric
        .into_iter()
        .filter(|(name, _)| name != METRIC_NAME)
        .collect();

    let length = cursor.be32()? as usize;
    Ok((labels, cursor.take(length)?))
}

/// Decodes one chunk object: whose lines these are, and what they say.
pub fn decode(object: &[u8]) -> Result<Chunk> {
    let (labels, chunk) = unwrap_object(object)?;

    let mut header = Cursor::new(chunk);
    if header.be32()? != MAGIC {
        return Err(broken("that is not a chunk: the magic number is wrong"));
    }
    let format = header.byte()?;
    if format == 0 || format > 4 {
        return Err(broken(format!(
            "chunk format {format}, which is not 1 to 4"
        )));
    }
    // Format 1 predates the encoding byte, and is always gzip.
    let encoding = match format {
        1 => 1,
        _ => header.byte()?,
    };

    let blocks = block_index(chunk, format)?;
    let entries: usize = blocks.iter().map(|block| block.entries).sum();

    let mut timestamps = TimestampNanosecondBuilder::with_capacity(entries);
    let mut lines = StringViewBuilder::with_capacity(entries);

    for block in &blocks {
        let compressed = chunk
            .get(block.offset..block.offset + block.length)
            .ok_or_else(|| broken("a block that reaches past the chunk"))?;
        let decompressed = decompress(encoding, compressed)?;

        // The lines point into the decompressed block rather than being copied
        // out of it, as `logfmt_parse` points into the file's own bytes.
        let buffer = Buffer::from_vec(decompressed);
        let block_id = lines.append_block(buffer.clone());
        read_entries(
            buffer.as_slice(),
            block,
            format,
            block_id,
            &mut timestamps,
            &mut lines,
        )?;
    }

    let entries = RecordBatch::try_new(
        chunk_schema(),
        vec![
            Arc::new(timestamps.finish()) as ArrayRef,
            Arc::new(lines.finish()) as ArrayRef,
        ],
    )
    .map_err(|e| broken(format!("building a batch: {e}")))?;

    Ok(Chunk { labels, entries })
}

/// The block index, which the trailer points at.
fn block_index(chunk: &[u8], format: u8) -> Result<Vec<Block>> {
    // Read backwards: the index offset is last, and format 4 put three more
    // lengths in front of it.
    let trailer = match format >= 4 {
        true => 32,
        false => 8,
    };
    let start = chunk
        .len()
        .checked_sub(trailer)
        .ok_or_else(|| broken("a chunk shorter than its own trailer"))?;

    let mut cursor = Cursor::new(&chunk[start..]);
    let offset = match format >= 4 {
        true => {
            let _metadata_length = cursor.take(8)?;
            let _metadata_offset = cursor.take(8)?;
            let _index_length = cursor.take(8)?;
            be64(cursor.take(8)?)?
        }
        false => be64(cursor.take(8)?)?,
    };

    let mut index = Cursor::new(
        chunk
            .get(offset..start)
            .ok_or_else(|| broken("a block index outside the chunk"))?,
    );
    let count = index.usize()?;

    (0..count)
        .map(|_| {
            let entries = index.usize()?;
            let _mint = index.varint()?;
            let _maxt = index.varint()?;
            let offset = index.usize()?;
            if format >= 3 {
                let _uncompressed = index.usize()?;
            }
            let length = index.usize()?;
            Ok(Block {
                entries,
                offset,
                length,
            })
        })
        .collect()
}

fn be64(bytes: &[u8]) -> Result<usize> {
    let value = u64::from_be_bytes(
        bytes
            .try_into()
            .map_err(|_| broken("a truncated 64-bit length"))?,
    );
    usize::try_from(value).map_err(|e| broken(format!("an offset that large: {e}")))
}

/// One block's entries: a timestamp, a line, and in format 4 the structured
/// metadata that goes with it.
fn read_entries(
    block: &[u8],
    extent: &Block,
    format: u8,
    block_id: u32,
    timestamps: &mut TimestampNanosecondBuilder,
    lines: &mut StringViewBuilder,
) -> Result<()> {
    let mut cursor = Cursor::new(block);

    for _ in 0..extent.entries {
        if cursor.done() {
            return Err(broken(format!(
                "a block promising {} entries ran out",
                extent.entries
            )));
        }

        // Loki's timestamps are nanoseconds already, which is the unit the
        // engine works in.
        timestamps.append_value(cursor.varint()?);

        let length = cursor.usize()?;
        let at = cursor.at;
        let line = cursor.take(length)?;
        std::str::from_utf8(line).map_err(|e| broken(format!("a line that is not UTF-8: {e}")))?;
        lines
            .try_append_view(block_id, at as u32, length as u32)
            .map_err(|e| broken(format!("viewing a line: {e}")))?;

        if format >= 4 {
            // The symbols are references into the chunk's own table, which
            // nothing reads yet; the length is here so they can be skipped
            // without resolving them.
            let symbols = cursor.usize()?;
            cursor.take(symbols)?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::AsArray;
    use datafusion::arrow::datatypes::TimestampNanosecondType;

    use super::*;

    /// A chunk Loki wrote, copied out of the compose stack's volume: format 4,
    /// gzip, with the structured metadata section a current Loki emits.
    ///
    /// The format is read off Go source, so the only test that means anything is
    /// one against bytes this engine did not produce.
    pub(super) const CHUNK: &[u8] = include_bytes!("../tests/fixtures/loki-chunk.bin");

    #[test]
    fn a_real_chunk_decodes_to_its_lines() {
        let batch = decode(CHUNK).expect("decodes").entries;

        assert!(batch.num_rows() > 0, "a chunk with no entries");

        let timestamps = batch.column(0).as_primitive::<TimestampNanosecondType>();
        let lines = batch.column(1).as_string_view();

        // The generator writes a logfmt line a second, so the lines are its and
        // the timestamps ascend.
        let first = lines.value(0);
        assert!(
            first.contains("level=") && first.contains("service="),
            "got {first:?}"
        );
        assert!(
            (1..batch.num_rows()).all(|i| timestamps.value(i) >= timestamps.value(i - 1)),
            "entries within a chunk are ordered"
        );

        // Nanoseconds since the epoch, somewhere in this decade rather than in
        // 1970 or the far future — the unit is easy to get wrong by a thousand.
        let seconds = timestamps.value(0) / 1_000_000_000;
        assert!(
            (1_700_000_000..2_000_000_000).contains(&seconds),
            "timestamp {} is not a plausible instant",
            timestamps.value(0)
        );
    }

    /// The lines point into the decompressed block rather than being copied out
    /// of it, which is the same trick `logfmt_parse` plays on the file buffer.
    #[test]
    fn long_lines_view_the_block() {
        let batch = decode(CHUNK).expect("decodes").entries;
        let lines = batch.column(1).as_string_view();

        assert!(
            !lines.data_buffers().is_empty(),
            "a view array with no blocks has copied everything"
        );
    }

    /// Anything that is not a chunk says so, rather than being read as one.
    #[test]
    fn rubbish_is_reported() {
        let mut object = CHUNK.to_vec();
        // Break the magic number, leaving the envelope intact.
        let chunk_at = 244 + 4;
        object[chunk_at] ^= 0xff;

        let error = match decode(&object) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("a broken chunk should be reported"),
        };
        assert!(error.contains("magic number"), "got {error}");
    }
}

#[cfg(test)]
mod header_tests {
    use super::tests::CHUNK;
    use super::*;

    /// The stream's labels come out of the chunk's own header, which is the only
    /// place they are: an index ref carries a fingerprint and nothing else.
    #[test]
    fn a_chunk_knows_whose_lines_it_holds() {
        let chunk = decode(CHUNK).expect("decodes");
        let labels: Vec<(&str, &str)> = chunk
            .labels
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect();

        assert_eq!(
            labels,
            vec![
                ("filename", "/logs/app.log"),
                ("job", "app"),
                ("service", "demo"),
                ("service_name", "demo"),
            ],
            "promtail's labels, with Loki's own __name__ left out"
        );
    }
}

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

use datafusion::arrow::array::{ListBuilder, StructBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::table::{LABELS, LINE, TIMESTAMP, label_fields, labels_type};

/// What a chunk carries: when, what, and whatever labels were attached to the
/// entry itself. The *stream's* labels live in the index rather than the chunk,
/// so a catalog adds those above this.
pub fn chunk_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(
            TIMESTAMP,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new(LINE, DataType::Utf8View, false),
        Field::new(LABELS, labels_type(), true),
    ]))
}

/// A chunk's symbol table: every structured-metadata name and value it uses,
/// once, with each entry referring to them by position.
///
/// The strings stay in the decompressed buffer and are handed out as views into
/// it, so a label costs sixteen bytes however often it repeats — which matters,
/// because structured metadata is per *entry*, not per stream.
struct Symbols {
    block: Buffer,
    /// Where each symbol is within `block`.
    spans: Vec<(u32, u32)>,
}

impl Symbols {
    /// None when the chunk predates structured metadata.
    fn none() -> Self {
        Self {
            block: Buffer::from_vec(Vec::<u8>::new()),
            spans: Vec::new(),
        }
    }

    /// Reads the section the trailer points at.
    ///
    /// The count is written *uncompressed* so a reader can size the table before
    /// decompressing — the labels themselves are compressed with the chunk's own
    /// codec, each as a length and its bytes.
    fn read(section: &[u8], encoding: u8) -> Result<Self> {
        let mut cursor = Cursor::new(section);
        let count = cursor.usize()?;
        let compressed = &section[cursor.at..];

        let decompressed = decompress(encoding, compressed, 0)?;
        let mut spans = Vec::with_capacity(count);
        let mut symbols = Cursor::new(&decompressed);
        for _ in 0..count {
            let length = symbols.usize()?;
            let at = symbols.at;
            symbols.take(length)?;
            spans.push((at as u32, length as u32));
        }

        Ok(Self {
            block: Buffer::from_vec(decompressed),
            spans,
        })
    }

    fn span(&self, symbol: usize) -> Result<(u32, u32)> {
        self.spans
            .get(symbol)
            .copied()
            .ok_or_else(|| broken(format!("symbol {symbol} of {}", self.spans.len())))
    }
}

/// `0x012EE56A`, the first four bytes of every chunk.
const MAGIC: u32 = 0x012E_E56A;

/// Loki's compression codecs, by the byte the header carries.
///
/// Gzip is what an ingester writes by default and snappy is what Loki's own
/// benchmark corpus is written with; `none` costs nothing. The rest name
/// themselves in the error rather than pretending — which is how the snappy case
/// was found, by a corpus that used it.
///
/// `size` is how much the block will hold, when the index says: reading into a
/// buffer that starts empty doubles it again and again, copying what it holds
/// each time.
fn decompress(encoding: u8, block: &[u8], size: usize) -> Result<Vec<u8>> {
    use std::io::Read as _;

    match encoding {
        0 => Ok(block.to_vec()),
        1 => {
            let mut out = Vec::with_capacity(size);
            flate2::read::GzDecoder::new(block)
                .read_to_end(&mut out)
                .map_err(|e| broken(format!("inflating a block: {e}")))?;
            Ok(out)
        }
        // Framed snappy, as Go's `snappy.NewReader` writes — the same format the
        // object's own header is in.
        4 => {
            let mut out = Vec::with_capacity(size);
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
    /// What the block decompresses to; 0 where the format does not say.
    uncompressed: usize,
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

    // Format 4 put the symbol table in front of the blocks, and the trailer says
    // where. Without it the per-entry references cannot be resolved, so a chunk
    // that has one is read before any block is.
    let symbols = match structured_metadata(chunk, format)? {
        Some(section) => Symbols::read(section, encoding)?,
        None => Symbols::none(),
    };

    let mut timestamps = TimestampNanosecondBuilder::with_capacity(entries);
    let mut lines = StringViewBuilder::with_capacity(entries);
    // Named for what it holds, since `labels` here is the *stream's*, from the
    // object's header.
    let mut metadata = ListBuilder::new(StructBuilder::from_fields(label_fields(), entries));
    // The symbols are views into their own block, as the lines are into theirs.
    for field in 0..2 {
        metadata
            .values()
            .field_builder::<StringViewBuilder>(field)
            .expect("label fields are Utf8View")
            .append_block(symbols.block.clone());
    }

    for block in &blocks {
        let compressed = chunk
            .get(block.offset..block.offset + block.length)
            .ok_or_else(|| broken("a block that reaches past the chunk"))?;
        let decompressed = decompress(encoding, compressed, block.uncompressed)?;

        // The lines point into the decompressed block rather than being copied
        // out of it, as `logfmt_parse` points into the file's own bytes.
        let buffer = Buffer::from_vec(decompressed);
        let block_id = lines.append_block(buffer.clone());
        read_entries(
            buffer.as_slice(),
            block,
            format,
            block_id,
            &symbols,
            &mut timestamps,
            &mut lines,
            &mut metadata,
        )?;
    }

    let entries = RecordBatch::try_new(
        chunk_schema(),
        vec![
            Arc::new(timestamps.finish()) as ArrayRef,
            Arc::new(lines.finish()) as ArrayRef,
            Arc::new(metadata.finish()) as ArrayRef,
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
            let uncompressed = match format >= 3 {
                true => index.usize()?,
                false => 0,
            };
            let length = index.usize()?;
            Ok(Block {
                entries,
                offset,
                length,
                uncompressed,
            })
        })
        .collect()
}

/// The structured metadata section, which only format 4 has.
///
/// Its length and offset are the first two of the four trailing lengths, read
/// backwards from the end as everything in the trailer is. The crc32 that
/// follows the section is not counted in the length, and is not checked here.
fn structured_metadata(chunk: &[u8], format: u8) -> Result<Option<&[u8]>> {
    if format < 4 {
        return Ok(None);
    }

    let start = chunk
        .len()
        .checked_sub(32)
        .ok_or_else(|| broken("a chunk shorter than its own trailer"))?;
    let mut cursor = Cursor::new(&chunk[start..]);
    let length = be64(cursor.take(8)?)?;
    let offset = be64(cursor.take(8)?)?;

    if length == 0 {
        return Ok(None);
    }

    chunk
        .get(offset..offset + length)
        .map(Some)
        .ok_or_else(|| broken("a metadata section outside the chunk"))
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
#[allow(clippy::too_many_arguments)]
fn read_entries(
    block: &[u8],
    extent: &Block,
    format: u8,
    block_id: u32,
    symbols: &Symbols,
    timestamps: &mut TimestampNanosecondBuilder,
    lines: &mut StringViewBuilder,
    metadata: &mut ListBuilder<StructBuilder>,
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
        cursor.take(length)?;
        // `try_append_view` checks the bytes are UTF-8 itself, so checking them
        // here as well would read every line twice.
        lines
            .try_append_view(block_id, at as u32, length as u32)
            .map_err(|e| {
                broken(format!(
                    "a line that is not UTF-8, or outside its block: {e}"
                ))
            })?;

        // Structured metadata: labels on the *entry* rather than the stream,
        // held as pairs of references into the chunk's symbol table. They go
        // into `labels` beside whatever a parser stage will add, because that
        // is what they are — labels that came from the data.
        if format >= 4 {
            // The section's length comes first, so a reader that does not want
            // the symbols can step over them.
            let section = cursor.usize()?;
            let end = cursor.at + section;
            let pairs = cursor.usize()?;

            // The two field builders are found once per entry, not once per
            // pair: a downcast through `dyn Any` is not free, and an entry has
            // a dozen pairs.
            let entry = metadata.values();
            let [names, values] = entry.field_builders_mut() else {
                return Err(broken("structured metadata is not a name and a value"));
            };
            let names = names
                .as_any_mut()
                .downcast_mut::<StringViewBuilder>()
                .expect("label fields are Utf8View");
            let values = values
                .as_any_mut()
                .downcast_mut::<StringViewBuilder>()
                .expect("label fields are Utf8View");
            for _ in 0..pairs {
                let (name, value) = (
                    symbols.span(cursor.usize()?)?,
                    symbols.span(cursor.usize()?)?,
                );
                // Block 0: the symbol table, registered once per chunk.
                names
                    .try_append_view(0, name.0, name.1)
                    .map_err(|e| broken(format!("viewing a symbol: {e}")))?;
                values
                    .try_append_view(0, value.0, value.1)
                    .map_err(|e| broken(format!("viewing a symbol: {e}")))?;
            }
            for _ in 0..pairs {
                entry.append(true);
            }

            if cursor.at != end {
                return Err(broken(format!(
                    "an entry's symbols ran {} bytes past their section",
                    cursor.at as i64 - end as i64
                )));
            }
        }
        metadata.append(true);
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

#[cfg(test)]
mod metadata_tests {
    use datafusion::arrow::array::{Array, AsArray};

    use super::*;

    /// A chunk from Loki's benchmark corpus, whose generator attaches labels to
    /// every *entry*: `level`, `detected_level`, a trace and span id, and the
    /// `resource_*` set. The other fixture has none, which is why there are two.
    const CHUNK: &[u8] = include_bytes!("../tests/fixtures/loki-chunk-metadata.bin");

    #[test]
    fn structured_metadata_lands_in_the_labels_column() {
        let chunk = decode(CHUNK).expect("decodes");
        let labels = chunk.entries.column(2).as_list::<i32>();

        assert_eq!(labels.len(), chunk.entries.num_rows());
        assert!(
            (0..labels.len()).any(|row| !labels.value(row).is_empty()),
            "a corpus whose entries all carry metadata produced none"
        );

        // The first row's pairs, as names and values rather than symbol numbers.
        let first = labels.value(0);
        let first = first.as_struct();
        let names = first.column(0).as_string_view();
        let values = first.column(1).as_string_view();
        let pairs: Vec<(&str, &str)> = (0..first.len())
            .map(|i| (names.value(i), values.value(i)))
            .collect();

        assert!(
            pairs.iter().any(|(name, _)| *name == "level"),
            "expected a level among {pairs:?}"
        );
        assert!(
            pairs
                .iter()
                .all(|(name, value)| !name.is_empty() && !value.is_empty()),
            "a symbol resolved to nothing: {pairs:?}"
        );
    }

    /// The names and values are views into the symbol table, not copies of it:
    /// structured metadata repeats per entry, so a chunk that copied every pair
    /// would hold the same few strings thousands of times.
    #[test]
    fn symbols_are_viewed_not_copied() {
        let chunk = decode(CHUNK).expect("decodes");
        let labels = chunk.entries.column(2).as_list::<i32>();
        let entries = labels.values().as_struct();

        for field in 0..2 {
            let column = entries.column(field).as_string_view();
            assert!(
                !column.data_buffers().is_empty(),
                "field {field} has no blocks, so every symbol was copied"
            );
        }
    }
}

//! Fetching the objects an index ref points at.
//!
//! Loki's chunks live in object storage under a key built from the ref itself,
//! so a ref is enough to find one — no listing, no second index lookup.
//!
//! The key is the schema's business and changes with it. This writes the v12+
//! form, which is what every TSDB deployment uses:
//!
//! ```text
//! <tenant>/<fingerprint>/<from>:<through>:<checksum>      all hexadecimal
//! ```
//!
//! …except on a filesystem store, where Loki base64-encodes the last segment
//! because a colon is awkward in a file name. That is `FSEncoder`, and it
//! applies to the leaf only: the directories stay readable.

use std::sync::Arc;

use base64::Engine as _;
use datafusion::error::{DataFusionError, Result};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::proto::indexgatewaypb::ChunkRef;

/// Where a catalog's chunks live.
#[derive(Clone)]
pub struct ChunkStore {
    store: Arc<dyn ObjectStore>,
    /// Whether to base64 the key's last segment, which a filesystem store does
    /// and an object store does not.
    base64_leaf: bool,
}

impl std::fmt::Debug for ChunkStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkStore")
            .field("base64_leaf", &self.base64_leaf)
            .finish_non_exhaustive()
    }
}

impl ChunkStore {
    /// Opens the store a `chunks=` parameter names.
    ///
    /// `file://` is a directory on disk — what Loki's filesystem storage writes,
    /// and what the compose environment uses. The object stores are not wired
    /// yet: their credentials belong in catalog configuration rather than in a
    /// URL, and saying so beats a URL that parses and then cannot read.
    pub fn open(uri: &str) -> Result<Self> {
        let Some((scheme, path)) = uri.split_once("://") else {
            return Err(DataFusionError::Plan(format!(
                "chunks {uri:?}: expected a URL such as file:///loki/chunks"
            )));
        };

        match scheme {
            "file" => {
                let store = LocalFileSystem::new_with_prefix(path)
                    .map_err(|e| DataFusionError::Plan(format!("chunks {uri:?}: {e}")))?;
                Ok(Self {
                    store: Arc::new(store),
                    base64_leaf: true,
                })
            }
            other => Err(DataFusionError::NotImplemented(format!(
                "chunks over {other}://: only file:// so far"
            ))),
        }
    }

    /// The key a ref points at.
    fn key(&self, chunk: &ChunkRef) -> String {
        // Hexadecimal throughout, and the times are milliseconds, as
        // `model.Time` is. Go prints these with `%x`, so no padding.
        let leaf = format!("{:x}:{:x}:{:x}", chunk.from, chunk.through, chunk.checksum);
        let leaf = match self.base64_leaf {
            true => base64::engine::general_purpose::STANDARD.encode(leaf),
            false => leaf,
        };

        format!("{}/{:x}/{leaf}", chunk.user_id, chunk.fingerprint)
    }

    /// One chunk's bytes.
    pub async fn get(&self, chunk: &ChunkRef) -> Result<Vec<u8>> {
        let key = self.key(chunk);
        let path = Path::parse(&key)
            .map_err(|e| DataFusionError::Execution(format!("chunk key {key:?}: {e}")))?;

        let bytes = self
            .store
            .get(&path)
            .await
            .map_err(|e| DataFusionError::Execution(format!("fetching chunk {key:?}: {e}")))?
            .bytes()
            .await
            .map_err(|e| DataFusionError::Execution(format!("reading chunk {key:?}: {e}")))?;

        Ok(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The key of the chunk in `tests/fixtures`, as Loki's filesystem storage
    /// named it. Built from the ref alone, which is the claim: a ref is enough
    /// to find its chunk.
    #[test]
    fn a_ref_addresses_its_chunk() {
        let store = ChunkStore {
            store: Arc::new(LocalFileSystem::new()),
            base64_leaf: true,
        };

        let chunk = ChunkRef {
            fingerprint: 0xc9e6_0837_df83_8417,
            user_id: "fake".to_string(),
            from: 0x01a2_3b6e_d0bd,
            through: 0x01a2_3b73_795b,
            checksum: 0x7eb7_8abd,
        };

        assert_eq!(
            store.key(&chunk),
            "fake/c9e60837df838417/MWEyM2I2ZWQwYmQ6MWEyM2I3Mzc5NWI6N2ViNzhhYmQ="
        );

        // An object store keeps the readable form.
        let store = ChunkStore {
            base64_leaf: false,
            ..store
        };
        assert_eq!(
            store.key(&chunk),
            "fake/c9e60837df838417/1a23b6ed0bd:1a23b73795b:7eb78abd"
        );
    }

    #[test]
    fn a_store_ducktails_cannot_read_says_so() {
        let error = match ChunkStore::open("s3://bucket/chunks") {
            Err(e) => e.to_string(),
            Ok(_) => panic!("s3 is not wired yet"),
        };
        assert!(error.contains("s3"), "got {error}");
    }
}

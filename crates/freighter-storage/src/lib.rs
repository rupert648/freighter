#![cfg_attr(docsrs, feature(doc_cfg))]

pub use freighter_api_types::storage::{StorageError, StorageResult};

pub mod s3_client;

pub mod fs;

/// Where a crate archive is stored, keyed by its checksum so a republished version never
/// overwrites an earlier archive.
fn crate_path(name: &str, version: &str, tarball_checksum: [u8; 32]) -> String {
    format!(
        "crates/{name}-{version}_{}.tar.gz",
        hex::encode(tarball_checksum)
    )
}

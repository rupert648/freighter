use freighter_api_types::index::request::Publish;
use freighter_api_types::index::response::CrateVersion;
use freighter_api_types::index::{IndexError, IndexResult, PublishedVersion, SparseEntries};
use serde::{Deserialize, Serialize};
use freighter_api_types::storage::{Bytes, Metadata, MetadataStorageProvider};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::RwLock as AsyncRwLock;
use tokio::sync::{RwLockReadGuard, RwLockWriteGuard};

/// Lowercase crate name -> lock for file access.
///
/// It holds a path to the json-lines metadata file to emphasise only locked access is allowed.
/// flock is not used here, because the directory is meant to be handled exclusively by
/// one index instance, and flock is meh anyway.
///
/// Strong `Arc` is held by current user of the path, so it's easier to clean up the hashmap
/// after last use of each lock.
pub(crate) struct AccessLocks<T> {
    locks: Mutex<HashMap<String, Weak<AsyncRwLock<T>>>>,
}

impl<T> AccessLocks<T> {
    pub fn new() -> Self {
        Self {
            locks: Mutex::default(),
        }
    }

    pub fn rwlock_for_key(&self, key: &str, object: T) -> Arc<AsyncRwLock<T>> {
        match self.locks.lock().unwrap().entry(key.to_owned()) {
            Entry::Occupied(mut e) => {
                if let Some(existing) = e.get().upgrade() {
                    existing
                } else {
                    let new_lock = Arc::new(AsyncRwLock::new(object));
                    *e.get_mut() = Arc::downgrade(&new_lock);
                    new_lock
                }
            }
            Entry::Vacant(e) => {
                let new_lock = Arc::new(AsyncRwLock::new(object));
                e.insert(Arc::downgrade(&new_lock));
                new_lock
            }
        }
    }

    pub fn on_unlocked(&self, key: &str) {
        let mut locks = self.locks.lock().unwrap();
        // Can drop the entry in the shared hashtable after the last user is dropped
        if let Some(entry) = locks.get_mut(key) && Weak::strong_count(entry) == 0 {
            locks.remove(key);
        }
    }
}

/// A filesystem path that can be locked for access
pub(crate) struct CrateMetaPath<'a> {
    rel_path: Option<Arc<AsyncRwLock<String>>>,
    key: String,
    fs: &'a (dyn MetadataStorageProvider + Send + Sync),
    locks: &'a AccessLocks<String>,
}

impl<'a> CrateMetaPath<'a> {
    pub fn new(
        fs: &'a (dyn MetadataStorageProvider + Send + Sync),
        locks: &'a AccessLocks<String>,
        key: String,
        file_rel_path: String,
    ) -> Self {
        let lockable_path = locks.rwlock_for_key(&key, file_rel_path);
        Self {
            fs,
            rel_path: Some(lockable_path),
            key,
            locks,
        }
    }

    pub async fn exclusive(&self) -> LockedMetaFile<'a, RwLockWriteGuard<'_, String>> {
        LockedMetaFile {
            fs: self.fs,
            rel_path: self.rel_path.as_ref().unwrap().write().await,
        }
    }

    pub async fn shared(&self) -> LockedMetaFile<'a, RwLockReadGuard<'_, String>> {
        LockedMetaFile {
            fs: self.fs,
            rel_path: self.rel_path.as_ref().unwrap().read().await,
        }
    }
}

impl Drop for CrateMetaPath<'_> {
    fn drop(&mut self) {
        let _ = self.rel_path.take(); // drop refcount
        self.locks.on_unlocked(&self.key);
    }
}

pub(crate) struct LockedMetaFile<'a, Guard> {
    rel_path: Guard,
    fs: &'a (dyn MetadataStorageProvider + Send + Sync),
}

impl LockedMetaFile<'_, RwLockReadGuard<'_, String>> {
    pub async fn deserialized(&self) -> IndexResult<(SparseEntries, Vec<PublishedVersion>, Option<Publish>)> {
        let res = self.fs.pull_file(&self.rel_path).await?;
        let (entries, published, publish) = deserialize_data(&res.data)?;
        Ok((SparseEntries {
            entries,
            last_modified: res.last_modified,
        }, published, publish))
    }
}

impl LockedMetaFile<'_, RwLockWriteGuard<'_, String>> {
    pub async fn deserialized(&self) -> IndexResult<(SparseEntries, Vec<PublishedVersion>, Option<Publish>)> {
        let res = self.fs.pull_file(&self.rel_path).await?;
        let (entries, published, publish) = deserialize_data(&res.data)?;
        Ok((SparseEntries {
            entries,
            last_modified: res.last_modified,
        }, published, publish))
    }

    pub async fn replace(
        &self,
        data: &[CrateVersion],
        published: &[PublishedVersion],
        publish: Option<&Publish>,
    ) -> IndexResult<()> {
        let bytes = serialize_data(data, published, publish)?;
        let meta = Metadata {
            content_type: Some("application/json"),
            content_length: Some(bytes.len()),
            cache_control: None,
            content_encoding: None,
            sha256: None,
            kv: HashMap::default(),
        };
        self.fs
            .put_file(&self.rel_path, bytes, meta)
            .await
            .map_err(|e| IndexError::ServiceError(e.into()))
    }

    pub async fn put_index_file(
        &self,
        versions: &[CrateVersion],
        published: &[PublishedVersion],
        latest_publish: &Publish,
    ) -> IndexResult<()> {
        let meta = Metadata {
            content_type: Some("application/json"),
            content_length: None,
            cache_control: None,
            content_encoding: None,
            sha256: None,
            kv: HashMap::default(),
        };

        self.fs
            .put_file(
                &self.rel_path,
                serialize_data(versions, published, Some(latest_publish))?,
                meta,
            )
            .await
            .map_err(|e| IndexError::ServiceError(e.into()))
    }
}

/// A meta file line recording one publication. The wrapper keeps it distinct from index
/// entries and from the trailing `Publish` line.
#[derive(Serialize, Deserialize)]
struct PublishedLine<T> {
    published: T,
}

pub(crate) fn deserialize_data(
    json_lines: &[u8],
) -> IndexResult<(Vec<CrateVersion>, Vec<PublishedVersion>, Option<Publish>)> {
    let mut versions = Vec::new();
    let mut published = Vec::new();
    let mut publish = None;

    for line in json_lines
        .split(|&c| c == b'\n')
        .filter(|line| !line.is_empty())
    {
        if publish.is_some() {
            tracing::error!(
                "invalid index file format. A `Publish` struct should be the last line"
            );
        }

        if let Ok(version) = serde_json::from_slice::<CrateVersion>(line) {
            versions.push(version);
        } else if let Ok(line) = serde_json::from_slice::<PublishedLine<PublishedVersion>>(line) {
            published.push(line.published);
        } else if let Ok(p) = serde_json::from_slice::<Publish>(line) {
            publish = Some(p);
        } else {
            return Err(IndexError::ServiceError(anyhow::anyhow!(
                "invalid index file format"
            )));
        }
    }

    Ok((versions, published, publish))
}

fn serialize_data(
    versions: &[CrateVersion],
    published: &[PublishedVersion],
    publish: Option<&Publish>,
) -> IndexResult<Bytes> {
    let mut json_lines = Vec::with_capacity((versions.len() + published.len() + 1) * 128);
    for v in versions {
        serde_json::to_writer(&mut json_lines, v)
            .map_err(|e| IndexError::ServiceError(e.into()))?;
        json_lines.push(b'\n');
    }

    for p in published {
        serde_json::to_writer(&mut json_lines, &PublishedLine { published: p })
            .map_err(|e| IndexError::ServiceError(e.into()))?;
        json_lines.push(b'\n');
    }

    if let Some(publish) = publish {
        serde_json::to_writer(&mut json_lines, publish)
            .map_err(|e| IndexError::ServiceError(e.into()))?;
        json_lines.push(b'\n');
    }

    Ok(json_lines.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENTRY: &str = r#"{"name":"demo","vers":"1.0.0","deps":[],"cksum":"0000000000000000000000000000000000000000000000000000000000000000","features":{},"v":2}"#;
    const PUBLISH: &str = r#"{"name":"demo","vers":"1.0.0","deps":[],"features":{}}"#;

    #[test]
    fn reads_meta_files_written_before_publications_were_recorded() {
        let (versions, published, publish) = deserialize_data(format!("{ENTRY}\n{PUBLISH}\n").as_bytes()).unwrap();

        assert_eq!(versions.len(), 1);
        assert!(published.is_empty());
        assert!(publish.is_some());
    }

    #[test]
    fn round_trips_publications() {
        let (versions, _, publish) = deserialize_data(format!("{ENTRY}\n{PUBLISH}\n").as_bytes()).unwrap();
        let publish = publish.unwrap();
        let mut recorded = PublishedVersion::new(&publish, chrono::DateTime::UNIX_EPOCH, None, 42);
        recorded.trustpub_data = Some(freighter_api_types::index::TrustedPublishing {
            provider: "github".to_owned(),
            repository: Some("owner/repo".to_owned()),
        });

        let bytes = serialize_data(&versions, std::slice::from_ref(&recorded), Some(&publish)).unwrap();
        let (versions, published, publish) = deserialize_data(&bytes).unwrap();

        assert_eq!(versions.len(), 1);
        assert_eq!(published.len(), 1);
        assert_eq!((published[0].vers.to_string(), published[0].crate_size), ("1.0.0".to_owned(), 42));
        assert_eq!(published[0].trustpub_data.as_ref().unwrap().provider, "github");
        assert!(publish.is_some());
    }
}

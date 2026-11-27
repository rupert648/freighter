use async_trait::async_trait;
use freighter_api_types::storage::{
    Bytes, FileResponse, Metadata, MetadataStorageProvider, StorageError, StorageProvider,
    StorageResult,
};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

pub struct FsStorageProvider {
    root: PathBuf,
}

impl FsStorageProvider {
    pub fn new(root: PathBuf) -> StorageResult<Self> {
        std::fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    fn abs_path(&self, path: &str) -> StorageResult<PathBuf> {
        let path = self.root.join(path);
        if !path.starts_with(&self.root) {
            return Err(StorageError::ServiceError(
                io::Error::from(io::ErrorKind::InvalidInput).into(),
            ));
        }
        Ok(path)
    }
}

#[async_trait]
impl MetadataStorageProvider for FsStorageProvider {
    async fn pull_file(&self, path: &str) -> StorageResult<FileResponse> {
        let mut file = File::open(self.root.join(path))?;
        let meta = file.metadata()?;
        let last_modified = meta.modified().ok().map(From::from);
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)?;
        Ok(FileResponse {
            last_modified,
            data: buf.into(),
        })
    }

    async fn put_file(&self, path: &str, file_bytes: Bytes, _meta: Metadata) -> StorageResult<()> {
        let path = self.abs_path(path)?;
        let parent = path.parent().unwrap();
        if !parent.exists() {
            std::fs::create_dir_all(parent)?;
        }
        let mut tmp = NamedTempFile::new_in(parent)?;
        tmp.write_all(&file_bytes)?;
        tmp.persist(path)
            .map_err(|e| StorageError::ServiceError(e.into()))?;
        Ok(())
    }

    async fn list_prefix(&self, path: &str) -> StorageResult<Vec<String>> {
        let start = self.abs_path(path)?;
        let mut out = Vec::new();
        append_dir(&start, &mut out)?;
        Ok(out)
    }

    async fn delete_file(&self, path: &str) -> StorageResult<()> {
        let path = self.abs_path(path)?;
        std::fs::remove_file(path)?;
        Ok(())
    }

    async fn healthcheck(&self) -> anyhow::Result<()> {
        if self.root.is_dir() {
            Ok(())
        } else {
            anyhow::bail!("root not a dir")
        }
    }
}

/// Stores crate archives alongside the index files, for registries that run without a bucket.
#[async_trait]
impl StorageProvider for FsStorageProvider {
    async fn pull_crate(
        &self,
        name: &str,
        version: &str,
        tarball_checksum: [u8; 32],
    ) -> StorageResult<FileResponse> {
        self.pull_file(&crate::crate_path(name, version, tarball_checksum))
            .await
    }

    async fn put_crate(
        &self,
        name: &str,
        version: &str,
        crate_bytes: Bytes,
        tarball_checksum: [u8; 32],
    ) -> StorageResult<()> {
        let path = crate::crate_path(name, version, tarball_checksum);
        self.put_file(&path, crate_bytes, Metadata::default()).await
    }

    async fn delete_crate(
        &self,
        name: &str,
        version: &str,
        tarball_checksum: [u8; 32],
    ) -> StorageResult<()> {
        self.delete_file(&crate::crate_path(name, version, tarball_checksum))
            .await
    }

    async fn healthcheck(&self) -> anyhow::Result<()> {
        MetadataStorageProvider::healthcheck(self).await
    }
}

fn append_dir(path: &Path, out: &mut Vec<String>) -> StorageResult<()> {
    for e in std::fs::read_dir(path)? {
        let e = e?;
        let ty = e.file_type()?;
        if ty.is_dir() {
            append_dir(&e.path(), out)?;
        }
        if let Ok(p) = e.path().into_os_string().into_string() {
            out.push(p);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stores_crate_archives_by_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let storage = FsStorageProvider::new(dir.path().to_path_buf()).unwrap();
        let archive = Bytes::from_static(b"archive");

        storage
            .put_crate("demo", "1.0.0", archive.clone(), [1; 32])
            .await
            .unwrap();
        let pulled = storage.pull_crate("demo", "1.0.0", [1; 32]).await.unwrap();
        assert_eq!(pulled.data, archive);
        assert!(storage.pull_crate("demo", "1.0.0", [2; 32]).await.is_err());

        storage
            .delete_crate("demo", "1.0.0", [1; 32])
            .await
            .unwrap();
        assert!(storage.pull_crate("demo", "1.0.0", [1; 32]).await.is_err());
    }
}

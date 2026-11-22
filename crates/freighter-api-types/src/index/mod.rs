use async_trait::async_trait;
use chrono::{DateTime, Utc};
use semver::Version;
use std::future::Future;
use std::pin::Pin;

use crate::ownership::response::ListedOwner;
use request::{ListQuery, Publish, PublishDependency};
use response::{CompletedPublication, CrateVersion, ListAll, SearchResults};

#[cfg(any(feature = "index", feature = "server", feature = "client"))]
use serde::{Deserialize, Serialize};

pub mod request;
pub mod response;

mod error;
pub use error::*;

pub type IndexResult<T> = Result<T, IndexError>;

#[derive(Debug, Default, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
#[cfg_attr(
    any(feature = "index", feature = "server", feature = "client"),
    derive(Serialize, Deserialize),
    serde(rename_all = "lowercase")
)]
#[cfg_attr(
    feature = "postgres",
    derive(postgres_types::ToSql, postgres_types::FromSql),
    postgres(name = "dependency_kind")
)]
pub enum DependencyKind {
    #[cfg_attr(feature = "postgres", postgres(name = "normal"))]
    #[default]
    Normal,
    #[cfg_attr(feature = "postgres", postgres(name = "dev"))]
    Dev,
    #[cfg_attr(feature = "postgres", postgres(name = "build"))]
    Build,
}

impl From<response::CrateVersion> for request::Publish {
    fn from(value: CrateVersion) -> Self {
        Self {
            name: value.name,
            vers: value.vers,
            deps: value
                .deps
                .into_iter()
                .map(|x| {
                    // This is the opposite of how Cargo.toml does it
                    let (package_name, explicit_name_in_toml) = if let Some(package) = x.package {
                        (package, Some(x.name))
                    } else {
                        (x.name, None)
                    };
                    PublishDependency {
                        name: package_name,
                        version_req: x.req,
                        features: x.features,
                        optional: x.optional,
                        default_features: x.default_features,
                        target: x.target,
                        kind: x.kind,
                        registry: x.registry,
                        explicit_name_in_toml,
                    }
                })
                .collect(),
            features: value.features,
            // Note: We do not carry over authors since its not in index
            authors: Vec::new(),
            description: None,
            documentation: None,
            homepage: None,
            readme: None,
            readme_file: None,
            keywords: vec![],
            categories: vec![],
            license: None,
            license_file: None,
            repository: None,
            badges: None,
            links: None,
        }
    }
}

/// Everything an index stores about a crate: its index entries and, for versions published
/// since Freighter started recording them, the matching publications.
pub struct CrateDetails {
    pub versions: Vec<CrateVersion>,
    pub published: Vec<PublishedVersion>,
}

pub struct SparseEntries {
    pub entries: Vec<CrateVersion>,
    pub last_modified: Option<DateTime<Utc>>,
}

/// What the registry recorded when a version was published, beyond its sparse index entry.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PublishedVersion {
    pub vers: Version,
    pub created_at: DateTime<Utc>,
    /// The user whose token published the version, if the auth backend can identify it.
    pub published_by: Option<ListedOwner>,
    /// Size of the `.crate` file in bytes.
    pub crate_size: u64,
    // Manifest metadata of this version. `Publish` keeps only the latest version's.
    pub description: Option<String>,
    pub documentation: Option<String>,
    pub homepage: Option<String>,
    pub license: Option<String>,
    pub repository: Option<String>,
    /// Set only by custom index providers: Freighter does not implement trusted publishing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trustpub_data: Option<TrustedPublishing>,
}

/// How a version was published through a trusted publisher, in crates.io's `trustpub_data` shape.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrustedPublishing {
    /// For example `github`.
    pub provider: String,
    /// The source repository the publishing workflow ran in, for example `owner/repo`.
    pub repository: Option<String>,
}

impl PublishedVersion {
    #[must_use]
    pub fn new(
        publish: &Publish,
        created_at: DateTime<Utc>,
        published_by: Option<ListedOwner>,
        crate_size: u64,
    ) -> Self {
        Self {
            vers: publish.vers.clone(),
            created_at,
            published_by,
            crate_size,
            description: publish.description.clone(),
            documentation: publish.documentation.clone(),
            homepage: publish.homepage.clone(),
            license: publish.license.clone(),
            repository: publish.repository.clone(),
            trustpub_data: None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CrateVersionExists {
    pub yanked: bool,
    /// Sha256 of the package
    pub tarball_checksum: [u8; 32],
}

/// A client for talking with a backing index database or storage medium.
///
/// Operations performed via this client MUST be atomic.
/// In the event of a conflict, [`IndexError::Conflict`] should be returned by an operation.
///
/// # Note
/// The index client does NOT authenticate user actions.
/// User actions should be authenticated before an operation is performed.
#[async_trait]
pub trait IndexProvider: Sync {
    type Config
    where
        Self: Sized;

    async fn healthcheck(&self) -> anyhow::Result<()>;

    /// Get the sparse index entry for a crate.
    ///
    /// If successful, a [`CrateVersion`] api object will be returned.
    ///
    /// If the crate could not be found in the index, [`None`] will be returned.
    ///
    /// If an error occurs while trying to generate the sparse entry, [`IndexError::ServiceError`]
    /// will be returned.
    async fn get_sparse_entry(&self, crate_name: &str) -> IndexResult<SparseEntries>;
    /// Confirm that a particular crate and version pair exists, and return its yank status
    async fn confirm_existence(
        &self,
        crate_name: &str,
        version: &Version,
    ) -> IndexResult<CrateVersionExists>;
    /// Yank a crate version.
    async fn yank_crate(&self, crate_name: &str, version: &Version) -> IndexResult<()>;
    /// Unyank a crate version
    async fn unyank_crate(&self, crate_name: &str, version: &Version) -> IndexResult<()>;
    /// Search the index for crates satisfying a query string, returning up to `limit` results.
    ///
    /// The syntax and semantics of the search are up to the implementation to define.
    async fn search(&self, query_string: &str, limit: usize) -> IndexResult<SearchResults>;
    /// Publish a crate version.
    ///
    /// `published` describes this publication. Providers that serve per-version metadata
    /// should store it alongside the index entry.
    ///
    /// `end_step` is a future to run after the crate has been submitted to the index, but before
    /// any transactional commits have occurred.
    /// If it fails, the operation MUST be rolled back.
    async fn publish(
        &self,
        version: &Publish,
        published: &PublishedVersion,
        tarball_checksum: [u8; 32],
        end_step: Pin<&mut (dyn Future<Output = IndexResult<()>> + Send)>,
    ) -> IndexResult<CompletedPublication>;
    /// Get the index entries and recorded publications of a crate, for the crates.io-compatible
    /// metadata API.
    ///
    /// If the crate could not be found in the index, [`IndexError::NotFound`] will be returned.
    async fn get_crate(&self, crate_name: &str) -> IndexResult<CrateDetails> {
        let _ = crate_name;
        Err(IndexError::Unimplemented)
    }

    /// List crates in the index, optionally specifying pagination.
    ///
    /// If no pagination is provided, all crates should be returned.
    async fn list(&self, pagination: &ListQuery) -> IndexResult<ListAll>;
}

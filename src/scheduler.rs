use std::path::{Path, PathBuf};

use async_trait::async_trait;
use uuid::Uuid;

use crate::{
    db::DownloadRepo, domain::DownloadStatus, error::AppError, storage::resolve_stored_download_dir,
};

/// Serializes the hand-off of a pending row with DELETE of that same UUID.
/// Use bounded lock striping so waiting for a cancellation does not block all jobs.
pub(crate) fn job_lock(id: Uuid) -> &'static tokio::sync::Mutex<()> {
    static LOCKS: [tokio::sync::Mutex<()>; 64] = [const { tokio::sync::Mutex::const_new(()) }; 64];
    &LOCKS[usize::from(id.as_bytes()[15]) % LOCKS.len()]
}

pub(crate) async fn start_pending_download(
    repo: &DownloadRepo,
    scheduler: &dyn DownloadScheduler,
    storage_root: &Path,
    allow_http_trackers: bool,
    id: Uuid,
) -> Result<(), AppError> {
    let _guard = job_lock(id).lock().await;
    let Some(row) = repo.get_download(id).await? else {
        return Ok(());
    };
    if row.status != DownloadStatus::PendingMetadata.as_db() {
        return Ok(());
    }

    let result = async {
        let storage_dir =
            resolve_stored_download_dir(storage_root, id, Path::new(&row.storage_dir)).await?;
        match tokio::fs::create_dir(&storage_dir).await {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                resolve_stored_download_dir(storage_root, id, &storage_dir).await?;
            }
            Err(err) => return Err(AppError::Storage(err.to_string())),
        }
        scheduler
            .schedule(ScheduledDownload {
                id,
                magnet_uri: row.magnet_uri,
                storage_dir,
                allow_http_trackers,
            })
            .await
    }
    .await;

    if result.is_err() {
        // Preserve the row (and diagnostic status) for duplicates that have
        // already received its ID. The regular failed-row cleanup owns its dir.
        repo.mark_failed(id, "could not dispatch pending download")
            .await?;
    }
    result
}

#[derive(Clone, Debug)]
pub struct ScheduledDownload {
    pub id: Uuid,
    pub magnet_uri: String,
    pub storage_dir: PathBuf,
    pub allow_http_trackers: bool,
}

#[async_trait]
pub trait DownloadScheduler: Send + Sync {
    async fn schedule(&self, job: ScheduledDownload) -> Result<(), AppError>;
    async fn cancel(&self, id: Uuid) -> Result<bool, AppError>;

    /// Stops all running work. Called once on graceful shutdown.
    async fn shutdown(&self) {}
}

pub struct NoopScheduler;

#[async_trait]
impl DownloadScheduler for NoopScheduler {
    async fn schedule(&self, _job: ScheduledDownload) -> Result<(), AppError> {
        Ok(())
    }

    async fn cancel(&self, _id: Uuid) -> Result<bool, AppError> {
        Ok(false)
    }
}

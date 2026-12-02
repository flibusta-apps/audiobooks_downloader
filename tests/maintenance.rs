mod support;

use audiobooks_downloader::{
    domain::DownloadStatus,
    maintenance::{expire_due_downloads, restart_pending_downloads, run_startup_recovery},
};
use chrono::{Duration, Utc};
use sqlx::query;
use std::path::Path;

#[tokio::test]
async fn expired_retention_removes_only_old_expired_rows_and_cascades_files() {
    let app = support::spawn().await;
    let old = app
        .insert_download_with_file(DownloadStatus::Expired, "old.mp3", b"audio", None)
        .await;
    let recent = app
        .insert_download_with_file(DownloadStatus::Expired, "recent.mp3", b"audio", None)
        .await;
    let failed = app.insert_pending_download().await;
    app.repo.mark_failed(failed, "failed").await.unwrap();
    for id in [old, failed] {
        query("UPDATE downloads SET updated_at = ? WHERE id = ?")
            .bind(Utc::now() - Duration::days(31))
            .bind(id)
            .execute(&app.pool)
            .await
            .unwrap();
    }
    let removed = audiobooks_downloader::maintenance::cleanup_stale_expired_downloads(
        &app.repo,
        &app.storage_root,
        30,
    )
    .await
    .unwrap();
    assert_eq!(removed, 1);
    assert!(app.repo.get_download(old).await.unwrap().is_none());
    assert!(app.repo.list_files(old).await.unwrap().is_empty());
    assert!(!app.storage_root.join(old.to_string()).exists());
    assert!(app.repo.get_download(recent).await.unwrap().is_some());
    assert_eq!(app.repo.list_files(recent).await.unwrap().len(), 1);
    assert!(app.repo.get_download(failed).await.unwrap().is_some());
}

#[tokio::test]
async fn startup_recovery_marks_active_jobs_interrupted() {
    let app = support::spawn().await;
    let id = app.insert_pending_download().await;

    app.repo
        .mark_metadata_ready(id, "Example Book", 1024, Utc::now(), &[])
        .await
        .unwrap();

    let storage_dir = app.storage_root.join(id.to_string());
    assert!(tokio::fs::try_exists(&storage_dir).await.unwrap());

    run_startup_recovery(&app.repo, &app.storage_root)
        .await
        .unwrap();

    let row = app.repo.get_download(id).await.unwrap().unwrap();

    assert_eq!(row.status, DownloadStatus::Interrupted.as_db());
    assert_eq!(
        row.error_message.as_deref(),
        Some("service restarted before download completed")
    );
    assert!(!tokio::fs::try_exists(&storage_dir).await.unwrap());
}

#[tokio::test]
async fn startup_redispatches_pending_download_with_missing_directory() {
    let app = support::spawn().await;
    let id = app.insert_pending_download().await;
    let path = app.storage_root.join(id.to_string());
    tokio::fs::remove_dir(&path).await.unwrap();
    run_startup_recovery(&app.repo, &app.storage_root)
        .await
        .unwrap();
    assert_eq!(
        app.repo.get_download(id).await.unwrap().unwrap().status,
        DownloadStatus::PendingMetadata.as_db()
    );
    restart_pending_downloads(&app.repo, app.scheduler.as_ref(), &app.storage_root, false)
        .await
        .unwrap();
    assert!(path.is_dir());
    assert_eq!(app.scheduler.scheduled_count().await, 1);
}

#[tokio::test]
async fn ttl_expiration_marks_finished_jobs_expired_and_removes_storage_dirs() {
    let app = support::spawn().await;
    let id = app
        .insert_download_with_file(
            DownloadStatus::Completed,
            "Book/01.mp3",
            b"audio-data",
            Some(Utc::now() - Duration::seconds(5)),
        )
        .await;

    let storage_dir = app.storage_root.join(id.to_string());
    assert!(tokio::fs::try_exists(&storage_dir).await.unwrap());
    assert!(
        tokio::fs::try_exists(&Path::new(&storage_dir).join("Book/01.mp3"))
            .await
            .unwrap()
    );

    let expired = expire_due_downloads(&app.repo, &app.storage_root)
        .await
        .unwrap();
    let row = app.repo.get_download(id).await.unwrap().unwrap();

    assert_eq!(expired, 1);
    assert_eq!(row.status, DownloadStatus::Expired.as_db());
    assert!(!tokio::fs::try_exists(&storage_dir).await.unwrap());
}

#[tokio::test]
async fn startup_recovery_expires_completed_rows_with_missing_storage() {
    let app = support::spawn().await;
    let id = app
        .insert_download_with_file(
            DownloadStatus::Completed,
            "Book/01.mp3",
            b"audio-data",
            Some(Utc::now() + Duration::seconds(60)),
        )
        .await;

    let storage_dir = app.storage_root.join(id.to_string());
    tokio::fs::remove_dir_all(&storage_dir).await.unwrap();

    run_startup_recovery(&app.repo, &app.storage_root)
        .await
        .unwrap();

    let row = app.repo.get_download(id).await.unwrap().unwrap();
    assert_eq!(row.status, DownloadStatus::Expired.as_db());
}

#[tokio::test]
async fn ttl_expiration_skips_rows_with_storage_dirs_outside_storage_root() {
    let app = support::spawn().await;
    let id = app
        .insert_download_with_file(
            DownloadStatus::Completed,
            "Book/01.mp3",
            b"audio-data",
            Some(Utc::now() - Duration::seconds(5)),
        )
        .await;
    let outside = tempfile::tempdir().unwrap();
    let outside_path = outside.path().join("keep-me");
    tokio::fs::create_dir_all(&outside_path).await.unwrap();

    query("UPDATE downloads SET storage_dir = ? WHERE id = ?")
        .bind(outside_path.to_string_lossy().into_owned())
        .bind(id)
        .execute(&app.pool)
        .await
        .unwrap();

    let expired = expire_due_downloads(&app.repo, &app.storage_root)
        .await
        .unwrap();
    let row = app.repo.get_download(id).await.unwrap().unwrap();

    assert_eq!(expired, 0);
    assert_eq!(row.status, DownloadStatus::Completed.as_db());
    assert!(tokio::fs::try_exists(&outside_path).await.unwrap());
}

#[tokio::test]
async fn stale_failed_downloads_are_removed_with_their_directories() {
    let app = support::spawn().await;
    let id = app.insert_pending_download().await;
    app.repo.mark_failed(id, "boom").await.unwrap();
    let dir = app.storage_root.join(id.to_string());

    let kept = audiobooks_downloader::maintenance::cleanup_stale_failed_downloads(
        &app.repo,
        &app.storage_root,
        3600,
    )
    .await
    .unwrap();
    assert_eq!(kept, 0);
    assert!(dir.exists());

    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let removed = audiobooks_downloader::maintenance::cleanup_stale_failed_downloads(
        &app.repo,
        &app.storage_root,
        1,
    )
    .await
    .unwrap();

    assert_eq!(removed, 1);
    assert!(!dir.exists());
    assert!(app.repo.get_download(id).await.unwrap().is_none());
}

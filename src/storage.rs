use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

use crate::error::AppError;

/// Validates stored relative paths loaded from internal state; invalid values
/// are treated as storage corruption rather than client input errors.
pub fn resolve_relative_path(input: &str) -> Result<PathBuf, AppError> {
    if input.is_empty() {
        return Err(AppError::Storage(
            "empty relative paths are not allowed".to_string(),
        ));
    }

    let path = Path::new(input);
    if path.is_absolute() {
        return Err(AppError::Storage(
            "absolute paths are not allowed".to_string(),
        ));
    }

    for component in path.components() {
        match component {
            Component::Normal(_) => {}
            _ => {
                return Err(AppError::Storage(
                    "path traversal is not allowed".to_string(),
                ))
            }
        }
    }

    Ok(path.to_path_buf())
}

pub fn build_file_path(storage_dir: &Path, relative_path: &str) -> Result<PathBuf, AppError> {
    Ok(storage_dir.join(resolve_relative_path(relative_path)?))
}

pub async fn resolve_stored_download_dir(
    storage_root: &Path,
    id: Uuid,
    storage_dir: &Path,
) -> Result<PathBuf, AppError> {
    let key = id.to_string();
    let root = canonicalize_path(storage_root).await?;
    let expected = root.join(&key);
    // Check the UUID component before canonicalizing the parent; canonicalizing
    // the entire stored path would hide a symlink at the UUID component.
    if storage_dir.file_name() != Some(key.as_ref()) {
        return Err(AppError::Storage(
            "invalid download storage directory".into(),
        ));
    }
    let parent = storage_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // Only accept the configured parent (or its canonical spelling), not a
    // third directory alias supplied by a stored row.
    if parent != storage_root && parent != root {
        return Err(AppError::Storage(
            "download directory is not an immediate child of storage root".into(),
        ));
    }

    match tokio::fs::symlink_metadata(&expected).await {
        Ok(meta) if meta.is_dir() => Ok(expected),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(expected),
        Ok(_) => Err(AppError::Storage(
            "download directory is a symlink or not a directory".into(),
        )),
        Err(err) => Err(AppError::Storage(err.to_string())),
    }
}

pub async fn resolve_stored_file_path(
    storage_root: &Path,
    id: Uuid,
    storage_dir: &Path,
    relative_path: &str,
) -> Result<PathBuf, AppError> {
    let relative_path = resolve_relative_path(relative_path)?;
    let storage_dir = resolve_stored_download_dir(storage_root, id, storage_dir).await?;

    let file_path = canonicalize_path(&storage_dir.join(relative_path)).await?;
    if !file_path.starts_with(&storage_dir) {
        return Err(AppError::Storage(
            "resolved file path escaped download directory".to_string(),
        ));
    }

    Ok(file_path)
}

pub async fn delete_dir_if_exists(path: &Path) -> Result<(), AppError> {
    match tokio::fs::remove_dir_all(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(AppError::Storage(error.to_string())),
    }
}

/// Takes an exclusive advisory lock on `<storage_root>/.lock`, failing if
/// another instance holds it. The lock lives as long as the returned file.
pub fn acquire_instance_lock(storage_root: &Path) -> Result<std::fs::File, AppError> {
    std::fs::create_dir_all(storage_root).map_err(|error| AppError::Storage(error.to_string()))?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(storage_root.join(".lock"))
        .map_err(|error| AppError::Storage(error.to_string()))?;

    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => {
            AppError::Storage("another instance is already using this storage root".to_string())
        }
        std::fs::TryLockError::Error(error) => AppError::Storage(error.to_string()),
    })?;

    Ok(file)
}

async fn canonicalize_path(path: &Path) -> Result<PathBuf, AppError> {
    tokio::fs::canonicalize(path)
        .await
        .map_err(|error| AppError::Storage(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use tempfile::tempdir;

    #[test]
    fn accepts_nested_relative_paths() {
        assert_eq!(
            resolve_relative_path("Book/01.mp3").unwrap(),
            Path::new("Book/01.mp3")
        );
    }

    #[test]
    fn rejects_parent_segments() {
        assert!(resolve_relative_path("../secret.txt").is_err());
    }

    #[test]
    fn rejects_absolute_paths() {
        assert!(resolve_relative_path("/tmp/file.mp3").is_err());
    }

    #[test]
    fn rejects_empty_paths() {
        assert!(resolve_relative_path("").is_err());
    }

    #[test]
    fn instance_lock_is_exclusive() {
        let root = tempdir().unwrap();
        let first = acquire_instance_lock(root.path()).unwrap();

        assert!(acquire_instance_lock(root.path()).is_err());

        drop(first);
        assert!(acquire_instance_lock(root.path()).is_ok());
    }

    #[tokio::test]
    async fn resolves_existing_storage_dirs_under_root() {
        let root = tempdir().unwrap();
        let id = Uuid::now_v7();
        let storage_dir = root.path().join(id.to_string());

        tokio::fs::create_dir_all(&storage_dir).await.unwrap();

        assert_eq!(
            resolve_stored_download_dir(root.path(), id, &storage_dir)
                .await
                .unwrap(),
            storage_dir.canonicalize().unwrap()
        );
    }

    #[tokio::test]
    async fn resolves_missing_storage_dirs_under_root() {
        let root = tempdir().unwrap();
        let id = Uuid::now_v7();
        let storage_dir = root.path().join(id.to_string());

        assert_eq!(
            resolve_stored_download_dir(root.path(), id, &storage_dir)
                .await
                .unwrap(),
            storage_dir
        );
    }

    #[tokio::test]
    async fn rejects_storage_dirs_outside_root() {
        let root = tempdir().unwrap();
        let outside = tempdir().unwrap();
        let id = Uuid::now_v7();

        assert!(
            resolve_stored_download_dir(root.path(), id, &outside.path().join(id.to_string()))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn rejects_root_sibling_and_symlink() {
        let root = tempdir().unwrap();
        let id = Uuid::now_v7();
        let sibling = root.path().join(Uuid::now_v7().to_string());
        std::fs::create_dir(&sibling).unwrap();
        let expected = root.path().join(id.to_string());
        std::os::unix::fs::symlink(&sibling, &expected).unwrap();
        for path in [root.path(), sibling.as_path(), expected.as_path()] {
            assert!(resolve_stored_download_dir(root.path(), id, path)
                .await
                .is_err());
        }
    }
}

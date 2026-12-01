use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
    sync::Mutex,
};

use nix::sys::statvfs::statvfs;
use uuid::Uuid;

pub(crate) struct StorageBudget {
    root: PathBuf,
    max: u64,
    min_free: u64,
    active: Mutex<HashMap<Uuid, (u64, u64)>>,
}

#[derive(Debug)]
pub(crate) enum ReserveError {
    Budget,
    FreeSpace,
    Inspect(io::Error),
}

impl From<io::Error> for ReserveError {
    fn from(error: io::Error) -> Self {
        Self::Inspect(error)
    }
}

impl StorageBudget {
    pub(crate) fn new(root: PathBuf, max: u64, min_free: u64) -> Self {
        Self {
            root,
            max,
            min_free,
            active: Mutex::default(),
        }
    }

    pub(crate) fn reserve(&self, id: Uuid, size: u64, files: usize) -> Result<(), ReserveError> {
        let mut active = self.active.lock().unwrap_or_else(|err| err.into_inner());
        let (reserved, reserved_free) =
            active
                .values()
                .fold((0u64, 0u64), |(bytes, disk), &(size, disk_size)| {
                    (bytes.saturating_add(size), disk.saturating_add(disk_size))
                });
        let mut remaining = self
            .max
            .checked_sub(reserved)
            .and_then(|left| left.checked_sub(size))
            .ok_or(ReserveError::Budget)?;

        // Include completed, failed and orphaned payload dirs. Active dirs
        // are already charged at their full metadata size, not just bytes written.
        // Also include any pre-existing bytes for the candidate conservatively.
        let mut existing_candidate = 0;
        let entries = fs::read_dir(&self.root)?;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let Some(entry_id) = name.to_str().and_then(|name| Uuid::parse_str(name).ok()) else {
                continue;
            };
            if name == entry_id.to_string().as_str()
                && !active.contains_key(&entry_id)
                && entry.file_type()?.is_dir()
            {
                let before = remaining;
                charge_dir(&entry.path(), &mut remaining)?;
                if entry_id == id {
                    existing_candidate = before - remaining;
                }
            }
        }

        let stats =
            statvfs(self.root.as_path()).map_err(|err| io::Error::from_raw_os_error(err as i32))?;
        let block = u128::from(stats.fragment_size());
        let available = u128::from(stats.blocks_available()).saturating_mul(block);
        // Include block rounding (up to one block per file); subtract other
        // reservations in full even if some of those bytes are already written.
        let disk_size = u128::from(size).saturating_add((files as u128).saturating_mul(block));
        if disk_size
            > available
                .saturating_sub(self.min_free.into())
                .saturating_sub(reserved_free.into())
        {
            return Err(ReserveError::FreeSpace);
        }
        active.insert(
            id,
            (
                size + existing_candidate,
                u64::try_from(disk_size).map_err(|_| ReserveError::FreeSpace)?,
            ),
        );
        Ok(())
    }

    pub(crate) fn release(&self, id: Uuid) {
        self.active
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&id);
    }
}

fn charge_dir(path: &Path, remaining: &mut u64) -> Result<(), ReserveError> {
    let mut dirs = vec![path.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let entries = match fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        for entry in entries {
            let entry = entry?;
            // Ignore symlinks; never scan outside the service's payload tree.
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };
            if metadata.is_dir() {
                dirs.push(entry.path());
            } else if metadata.is_file() {
                *remaining = remaining
                    .checked_sub(metadata.len())
                    .ok_or(ReserveError::Budget)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn existing_and_reserved_payloads_share_the_budget() {
        let root = tempfile::tempdir().unwrap();
        let completed = root.path().join(Uuid::now_v7().to_string());
        fs::create_dir(&completed).unwrap();
        fs::write(completed.join("payload"), [0; 10]).unwrap();
        let budget = StorageBudget::new(root.path().into(), 50, 1);
        let first = Uuid::now_v7();
        let second = Uuid::now_v7();
        budget.reserve(first, 30, 1).unwrap();
        assert!(matches!(
            budget.reserve(second, 11, 1),
            Err(ReserveError::Budget)
        ));
        budget.release(first);
        budget.reserve(second, 40, 1).unwrap();
    }

    #[test]
    fn free_space_reserve_blocks_admission() {
        let root = tempfile::tempdir().unwrap();
        let budget = StorageBudget::new(root.path().into(), 50, u64::MAX);
        assert!(matches!(
            budget.reserve(Uuid::now_v7(), 1, 1),
            Err(ReserveError::FreeSpace)
        ));
    }
}

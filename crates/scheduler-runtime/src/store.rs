use std::collections::HashMap;
use std::time::Duration;

use parking_lot::RwLock;
use scheduler_core::{SchedulerError, StateStore, TaskId, TaskRecord, TaskStatus};

/// Fast in-memory [`StateStore`] backed by [`parking_lot::RwLock`].
///
/// Serves as the `v1` default; swap for a `SQLite` / `PostgreSQL` WAL adapter in `v2+`.
#[derive(Debug, Default)]
pub struct InMemoryStateStore {
    tasks: RwLock<HashMap<TaskId, TaskRecord>>,
}

impl InMemoryStateStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl StateStore for InMemoryStateStore {
    fn insert_task(&self, record: TaskRecord) -> Result<(), SchedulerError> {
        let mut guard = self.tasks.write();
        if guard.contains_key(&record.spec.id) {
            return Err(SchedulerError::DuplicateTask(record.spec.id));
        }
        guard.insert(record.spec.id.clone(), record);
        Ok(())
    }

    fn get_task(&self, id: &TaskId) -> Result<Option<TaskRecord>, SchedulerError> {
        Ok(self.tasks.read().get(id).cloned())
    }

    fn update_status(
        &self,
        id: &TaskId,
        status: TaskStatus,
        updated_at: Duration,
    ) -> Result<(), SchedulerError> {
        let mut guard = self.tasks.write();
        let record = guard
            .get_mut(id)
            .ok_or_else(|| SchedulerError::TaskNotFound(id.clone()))?;
        record.status = status;
        record.updated_at = updated_at;
        Ok(())
    }

    fn list_tasks(&self) -> Result<Vec<TaskRecord>, SchedulerError> {
        Ok(self.tasks.read().values().cloned().collect())
    }
}

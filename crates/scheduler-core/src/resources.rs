use std::collections::HashMap;

use crate::model::{ResourceId, ResourceRequirement, SchedulerError, TaskId};

/// Bounded resource quota and lock manager enforcing atomic all-or-nothing allocation.
#[derive(Debug, Default)]
pub struct ResourceManager {
    capacities: HashMap<ResourceId, u64>,
    in_use: HashMap<ResourceId, u64>,
}

impl ResourceManager {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or updates the total capacity of a named resource pool.
    pub fn register(&mut self, resource: ResourceId, capacity: u64) {
        self.capacities.insert(resource.clone(), capacity);
        self.in_use.entry(resource).or_insert(0);
    }

    /// Validates that every requirement references a registered resource and fits within total capacity.
    pub fn validate_requirements(
        &self,
        task_id: &TaskId,
        requirements: &[ResourceRequirement],
    ) -> Result<(), SchedulerError> {
        let mut totals: HashMap<&ResourceId, u64> = HashMap::new();
        for req in requirements {
            let entry = totals.entry(&req.resource).or_insert(0);
            *entry = entry.saturating_add(req.units);
        }

        for (resource, requested) in totals {
            let Some(&capacity) = self.capacities.get(resource) else {
                return Err(SchedulerError::UnknownResource {
                    task_id: task_id.clone(),
                    resource: resource.clone(),
                });
            };
            if requested > capacity {
                return Err(SchedulerError::ResourceCapacityExceeded {
                    task_id: task_id.clone(),
                    resource: resource.clone(),
                    requested,
                    capacity,
                });
            }
        }

        Ok(())
    }

    /// Returns `true` if all requested resources are currently available.
    #[must_use]
    pub fn can_acquire(&self, requirements: &[ResourceRequirement]) -> bool {
        let mut needed: HashMap<&ResourceId, u64> = HashMap::new();
        for req in requirements {
            let entry = needed.entry(&req.resource).or_insert(0);
            *entry = entry.saturating_add(req.units);
        }

        for (resource, units) in needed {
            let Some(&capacity) = self.capacities.get(resource) else {
                return false;
            };
            let used = self.in_use.get(resource).copied().unwrap_or(0);
            if used.saturating_add(units) > capacity {
                return false;
            }
        }

        true
    }

    /// Atomically reserves all requested resources if available.
    pub fn try_acquire(&mut self, requirements: &[ResourceRequirement]) -> bool {
        if !self.can_acquire(requirements) {
            return false;
        }

        for req in requirements {
            let entry = self.in_use.entry(req.resource.clone()).or_insert(0);
            *entry = entry.saturating_add(req.units);
        }
        true
    }

    /// Releases previously acquired resources back to the pool.
    pub fn release(&mut self, requirements: &[ResourceRequirement]) {
        for req in requirements {
            if let Some(used) = self.in_use.get_mut(&req.resource) {
                *used = used.saturating_sub(req.units);
            }
        }
    }

    /// Returns remaining available units for a registered resource.
    #[must_use]
    pub fn available(&self, resource: &ResourceId) -> Option<u64> {
        let capacity = *self.capacities.get(resource)?;
        let used = self.in_use.get(resource).copied().unwrap_or(0);
        Some(capacity.saturating_sub(used))
    }
}

use std::sync::Arc;

use kogwistar_store::{EventWriteStore, GraphMutationStore, ProjectionWriteStore};

use crate::{
    goal_store::KogwistarGoalStore, log_store::KogwistarLogStore,
    project_store::KogwistarProjectStore, read_state_store::KogwistarReadStateStore,
    thread_store::KogwistarThreadStore,
};

/// Concrete call-boundary facade replacing the SQLite `codex_state::StateRuntime`
/// for Codex consumers that expect `thread_goals()` and the other state-store
/// accessors. It owns no storage of its own: every surface reads and writes the
/// same canonical Kogwistar event stream, so dropping the facade and building a
/// new one over the same store recovers identical state (process-restart parity).
pub struct KogwistarStateFacade<S> {
    threads: KogwistarThreadStore<S>,
    goals: KogwistarGoalStore<S>,
    read_state: KogwistarReadStateStore<S>,
    projects: KogwistarProjectStore<S>,
    logs: KogwistarLogStore<S>,
}

impl<S: GraphMutationStore + EventWriteStore + ProjectionWriteStore + 'static>
    KogwistarStateFacade<S>
{
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        let workspace_id = workspace_id.into();
        Self {
            threads: KogwistarThreadStore::new(Arc::clone(&store), workspace_id.clone()),
            goals: KogwistarGoalStore::new(Arc::clone(&store), workspace_id.clone()),
            read_state: KogwistarReadStateStore::new(Arc::clone(&store), workspace_id.clone()),
            projects: KogwistarProjectStore::new(Arc::clone(&store), workspace_id.clone()),
            logs: KogwistarLogStore::new(store, workspace_id),
        }
    }

    pub fn threads(&self) -> &KogwistarThreadStore<S> {
        &self.threads
    }

    pub fn thread_goals(&self) -> &KogwistarGoalStore<S> {
        &self.goals
    }

    pub fn read_state(&self) -> &KogwistarReadStateStore<S> {
        &self.read_state
    }

    pub fn projects(&self) -> &KogwistarProjectStore<S> {
        &self.projects
    }

    pub fn logs(&self) -> &KogwistarLogStore<S> {
        &self.logs
    }
}

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Result, anyhow, bail};
use chrono::{DateTime, Utc};
use codex_protocol::ThreadId;
use codex_state::{
    CreatedProject, Project, ProjectRoot, ProjectSortKey, ProjectsPage, SortDirection,
};
use kogwistar_store::{
    EventWriteStore, GraphMutationStore, GraphRecord, NamedProjectionWrite, NewEntityEvent,
    ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, mutation, read_records, scope};

const PROJECTION_KEY: &str = "registry";

pub struct KogwistarProjectStore<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarProjectStore<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S: EventWriteStore + ProjectionWriteStore + GraphMutationStore + 'static>
    KogwistarProjectStore<S>
{
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    pub async fn thread_has_project(
        &self,
        thread_id: ThreadId,
        staged_project_id: Option<&str>,
    ) -> Result<bool> {
        if let Some(record) = self.thread_record(&thread_id.to_string()).await? {
            return Ok(thread_project(&record).is_some());
        }
        match staged_project_id {
            Some(project_id) => Ok(self
                .recover()
                .await?
                .registry
                .projects
                .contains_key(project_id)),
            None => Ok(false),
        }
    }

    pub async fn set_thread_project(
        &self,
        thread_id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<Option<String>>> {
        let _guard = self.operation_lock.lock().await;
        if let Some(project_id) = project_id
            && !self
                .recover()
                .await?
                .registry
                .projects
                .contains_key(project_id)
        {
            bail!("project not found: {project_id}");
        }
        self.write_thread_project(thread_id, project_id).await
    }

    pub async fn list_projects(
        &self,
        cursor: Option<&str>,
        limit: usize,
        sort_key: ProjectSortKey,
        sort_direction: SortDirection,
    ) -> Result<ProjectsPage> {
        if limit == 0 {
            bail!("project limit must be positive");
        }
        let registry = self.recover().await?.registry;
        let mut projects = Vec::new();
        for wire in registry.projects.values() {
            projects.push(self.hydrate(wire).await?);
        }
        projects.sort_by(|left, right| match sort_key {
            ProjectSortKey::Position => compare(&left.position, &right.position, sort_direction)
                .then_with(|| compare(&left.id, &right.id, sort_direction)),
            ProjectSortKey::RecencyAt => compare(
                &left.recency_at_ms.is_some(),
                &right.recency_at_ms.is_some(),
                SortDirection::Asc,
            )
            .then_with(|| compare(&left.recency_at_ms, &right.recency_at_ms, sort_direction))
            .then_with(|| compare(&left.id, &right.id, sort_direction)),
        });
        if let Some(cursor) = cursor {
            let (value, id) = parse_project_cursor(cursor, sort_key, sort_direction)?;
            projects.retain(|project| after_cursor(project, value, &id, sort_key, sort_direction));
        }
        let next_cursor = (projects.len() > limit)
            .then(|| project_cursor(&projects[limit - 1], sort_key, sort_direction));
        projects.truncate(limit);
        Ok(ProjectsPage {
            projects,
            next_cursor,
        })
    }

    pub async fn get_project(&self, id: &str) -> Result<Option<Project>> {
        let Some(wire) = self.recover().await?.registry.projects.get(id).cloned() else {
            return Ok(None);
        };
        self.hydrate(&wire).await.map(Some)
    }

    pub async fn get_project_by_idempotency_key(
        &self,
        idempotency_key: &str,
    ) -> Result<Option<Project>> {
        let registry = self.recover().await?.registry;
        let Some(project_id) = registry.idempotency.get(idempotency_key) else {
            return Ok(None);
        };
        let Some(wire) = registry.projects.get(project_id) else {
            bail!("idempotency key refers to deleted project: {idempotency_key}");
        };
        self.hydrate(wire).await.map(Some)
    }

    pub async fn create_project(
        &self,
        name: String,
        roots: Vec<ProjectRoot>,
        metadata: BTreeMap<String, String>,
        thread_ids: &[String],
        idempotency_key: &str,
    ) -> Result<CreatedProject> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover().await?;
        if let Some(project_id) = recovery.registry.idempotency.get(idempotency_key) {
            let Some(project) = recovery.registry.projects.get(project_id) else {
                bail!("idempotency key refers to deleted project: {idempotency_key}");
            };
            return Ok(CreatedProject {
                project: self.hydrate(project).await?,
                created: false,
            });
        }
        for thread_id in thread_ids {
            if self.thread_record(thread_id).await?.is_none() {
                bail!("thread not found: {thread_id}");
            }
        }
        let position = recovery
            .registry
            .projects
            .values()
            .map(|project| project.position)
            .max()
            .unwrap_or(-1)
            .checked_add(1)
            .ok_or_else(|| anyhow!("project position overflow"))?;
        let id = Uuid::now_v7().to_string();
        let now = Utc::now().timestamp_millis();
        let project = ProjectWire {
            id: id.clone(),
            name,
            roots,
            metadata,
            position,
            created_at_ms: now,
            updated_at_ms: now,
        };
        let mut registry = recovery.registry.clone();
        registry.projects.insert(id.clone(), project);
        registry
            .idempotency
            .insert(idempotency_key.to_owned(), id.clone());
        self.write_registry(recovery.expected_checkpoint, registry)
            .await?;
        for thread_id in thread_ids {
            self.write_thread_project(thread_id, Some(&id)).await?;
        }
        self.get_project(&id)
            .await?
            .map(|project| CreatedProject {
                project,
                created: true,
            })
            .ok_or_else(|| anyhow!("project disappeared after creation"))
    }

    pub async fn update_project(
        &self,
        id: &str,
        name: Option<String>,
        roots: Option<Vec<ProjectRoot>>,
        metadata: Option<BTreeMap<String, String>>,
    ) -> Result<Option<(Project, bool)>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover().await?;
        let Some(current) = recovery.registry.projects.get(id).cloned() else {
            return Ok(None);
        };
        let next_name = name.unwrap_or_else(|| current.name.clone());
        let next_roots = roots.unwrap_or_else(|| current.roots.clone());
        let next_metadata = metadata.unwrap_or_else(|| current.metadata.clone());
        if next_name == current.name
            && next_roots == current.roots
            && next_metadata == current.metadata
        {
            return self
                .hydrate(&current)
                .await
                .map(|project| Some((project, false)));
        }
        let mut registry = recovery.registry.clone();
        let updated = registry
            .projects
            .get_mut(id)
            .ok_or_else(|| anyhow!("project not found: {id}"))?;
        updated.name = next_name;
        updated.roots = next_roots;
        updated.metadata = next_metadata;
        updated.updated_at_ms = Utc::now().timestamp_millis();
        self.write_registry(recovery.expected_checkpoint, registry)
            .await?;
        self.get_project(id)
            .await?
            .map(|project| Some((project, true)))
            .ok_or_else(|| anyhow!("project disappeared after update"))
    }

    pub async fn move_project(
        &self,
        project_id: &str,
        before_project_id: Option<&str>,
    ) -> Result<Option<bool>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover().await?;
        let mut registry = recovery.registry.clone();
        let mut project_ids = registry
            .projects
            .values()
            .map(|project| (project.position, project.id.clone()))
            .collect::<Vec<_>>();
        project_ids.sort();
        let mut project_ids = project_ids
            .into_iter()
            .map(|(_, id)| id)
            .collect::<Vec<_>>();
        let Some(current_index) = project_ids.iter().position(|id| id == project_id) else {
            return Ok(None);
        };
        if before_project_id == Some(project_id) {
            bail!("project {project_id} cannot be moved before itself");
        }
        let original = project_ids.clone();
        project_ids.remove(current_index);
        let next_index = match before_project_id {
            Some(before) => project_ids
                .iter()
                .position(|id| id == before)
                .ok_or_else(|| anyhow!("before project not found: {before}"))?,
            None => project_ids.len(),
        };
        project_ids.insert(next_index, project_id.to_owned());
        if project_ids == original {
            return Ok(Some(false));
        }
        for (position, id) in project_ids.iter().enumerate() {
            if let Some(project) = registry.projects.get_mut(id) {
                project.position = position as i64;
            }
        }
        if let Some(project) = registry.projects.get_mut(project_id) {
            project.updated_at_ms = Utc::now().timestamp_millis();
        }
        self.write_registry(recovery.expected_checkpoint, registry)
            .await?;
        Ok(Some(true))
    }

    pub async fn delete_project(&self, id: &str) -> Result<Option<(Vec<String>, Vec<String>)>> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover().await?;
        if !recovery.registry.projects.contains_key(id) {
            return Ok(None);
        }
        let (active, archived) = self.project_threads(id).await?;
        let mut registry = recovery.registry.clone();
        registry.projects.remove(id);
        self.write_registry(recovery.expected_checkpoint, registry)
            .await?;
        for thread_id in active.iter().chain(archived.iter()) {
            self.write_thread_project(thread_id, None).await?;
        }
        Ok(Some((active, archived)))
    }

    pub async fn checkpoint_seq(&self) -> Result<Option<i64>> {
        Ok(self
            .store
            .named_projection(&self.namespace(), PROJECTION_KEY)
            .await?
            .map(|projection| projection.last_authoritative_seq))
    }

    pub async fn rebuild_project_projection(&self) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let recovery = self.recover().await?;
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(recovery.expected_checkpoint, recovery.registry, latest_seq)
            .await?;
        if self.checkpoint_seq().await? != Some(latest_seq) {
            bail!("project checkpoint rebuild did not advance");
        }
        Ok(())
    }

    async fn recover(&self) -> Result<Recovery> {
        let namespace = self.namespace();
        let checkpoint = self
            .store
            .named_projection(&namespace, PROJECTION_KEY)
            .await?;
        let (mut registry, after, expected_checkpoint) = match checkpoint {
            Some(projection) => {
                let registry: ProjectRegistryWire =
                    serde_json::from_value(Value::Object(projection.payload))?;
                let expected = (
                    projection.last_authoritative_seq,
                    projection.last_materialized_seq,
                );
                (registry, projection.last_authoritative_seq, Some(expected))
            }
            None => (ProjectRegistryWire::default(), 0, None),
        };
        for event in self
            .store
            .replay_events(&namespace, after, usize::MAX)
            .await?
        {
            registry = serde_json::from_value(event.payload)?;
        }
        Ok(Recovery {
            registry,
            expected_checkpoint,
        })
    }

    async fn write_registry(
        &self,
        expected_checkpoint: Option<(i64, i64)>,
        registry: ProjectRegistryWire,
    ) -> Result<()> {
        let event = self
            .store
            .append_entity_event(
                &self.namespace(),
                NewEntityEvent {
                    event_id: Uuid::new_v4().to_string(),
                    entity_kind: "codex.project_registry".to_owned(),
                    entity_id: self.workspace_id.clone(),
                    op: "registry.write".to_owned(),
                    payload: serde_json::to_value(&registry)?,
                },
            )
            .await?;
        self.write_checkpoint(expected_checkpoint, registry, event.event.seq)
            .await
    }

    async fn write_checkpoint(
        &self,
        expected_checkpoint: Option<(i64, i64)>,
        registry: ProjectRegistryWire,
        event_seq: i64,
    ) -> Result<()> {
        let payload = match serde_json::to_value(registry)? {
            Value::Object(payload) => payload,
            _ => return Err(anyhow!("project registry checkpoint must be an object")),
        };
        let (expected_authoritative, expected_materialized) = expected_checkpoint
            .map_or((None, None), |(authoritative, materialized)| {
                (Some(authoritative), Some(materialized))
            });
        let updated = self
            .store
            .compare_and_swap_named_projection(
                &self.namespace(),
                PROJECTION_KEY,
                expected_authoritative,
                expected_materialized,
                NamedProjectionWrite {
                    payload,
                    last_authoritative_seq: event_seq,
                    last_materialized_seq: event_seq,
                    projection_schema_version: 1,
                    materialization_status: "materialized".to_owned(),
                },
            )
            .await?;
        if !updated {
            bail!("project registry projection changed concurrently");
        }
        Ok(())
    }

    async fn hydrate(&self, wire: &ProjectWire) -> Result<Project> {
        Ok(Project {
            id: wire.id.clone(),
            name: wire.name.clone(),
            roots: wire.roots.clone(),
            metadata: wire.metadata.clone(),
            position: wire.position,
            created_at_ms: wire.created_at_ms,
            updated_at_ms: wire.updated_at_ms,
            recency_at_ms: self.recency_for_project(&wire.id).await?,
        })
    }

    async fn recency_for_project(&self, project_id: &str) -> Result<Option<i64>> {
        let mut recency = None;
        for record in self.thread_records().await? {
            if record.metadata.contains_key("archived_at")
                || thread_project(&record).as_deref() != Some(project_id)
            {
                continue;
            }
            if let Some(updated_at) = record.metadata.get("updated_at").and_then(Value::as_str) {
                let updated_at = DateTime::parse_from_rfc3339(updated_at)?.timestamp_millis();
                recency = Some(recency.map_or(updated_at, |current: i64| current.max(updated_at)));
            }
        }
        Ok(recency)
    }

    async fn project_threads(&self, project_id: &str) -> Result<(Vec<String>, Vec<String>)> {
        let mut active = Vec::new();
        let mut archived = Vec::new();
        for record in self.thread_records().await? {
            if thread_project(&record).as_deref() != Some(project_id) {
                continue;
            }
            let thread_id = record
                .metadata
                .get("thread_id")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("thread record {} has no thread_id", record.id))?;
            if record.metadata.contains_key("archived_at") {
                archived.push(thread_id.to_owned());
            } else {
                active.push(thread_id.to_owned());
            }
        }
        active.sort();
        archived.sort();
        Ok((active, archived))
    }

    async fn write_thread_project(
        &self,
        thread_id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<Option<String>>> {
        let Some(mut record) = self.thread_record(thread_id).await? else {
            return Ok(None);
        };
        let previous = thread_project(&record);
        if previous.as_deref() != project_id {
            let mut patch = record
                .metadata
                .get("metadata_patch")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_else(Map::new);
            patch.insert(
                "project_id".to_owned(),
                project_id.map_or(Value::Null, |id| Value::String(id.to_owned())),
            );
            record
                .metadata
                .insert("metadata_patch".to_owned(), Value::Object(patch));
            self.store
                .apply_graph_mutations_atomic(vec![mutation(
                    &scope(&self.workspace_id),
                    "node",
                    "REPLACE",
                    record,
                )])
                .await?;
        }
        Ok(Some(previous))
    }

    async fn thread_record(&self, thread_id: &str) -> Result<Option<GraphRecord>> {
        let records = read_records(
            self.store.as_ref(),
            &scope(&self.workspace_id),
            NODES_TABLE,
            Some(vec![format!("codex.thread:{thread_id}")]),
        )
        .await?;
        Ok(records.into_iter().find(|record| {
            !is_tombstoned(record)
                && record.metadata.get("codex_kind").and_then(Value::as_str) == Some("codex.thread")
        }))
    }

    async fn thread_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(read_records(
            self.store.as_ref(),
            &scope(&self.workspace_id),
            NODES_TABLE,
            None,
        )
        .await?
        .into_iter()
        .filter(|record| {
            !is_tombstoned(record)
                && record.metadata.get("codex_kind").and_then(Value::as_str) == Some("codex.thread")
        })
        .collect())
    }

    fn namespace(&self) -> String {
        format!("codex.projects:{}", self.workspace_id)
    }
}

struct Recovery {
    registry: ProjectRegistryWire,
    expected_checkpoint: Option<(i64, i64)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ProjectRegistryWire {
    projects: BTreeMap<String, ProjectWire>,
    idempotency: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ProjectWire {
    id: String,
    name: String,
    roots: Vec<ProjectRoot>,
    metadata: BTreeMap<String, String>,
    position: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
}

fn thread_project(record: &GraphRecord) -> Option<String> {
    record
        .metadata
        .get("metadata_patch")
        .and_then(|patch| patch.get("project_id"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn compare<T: Ord>(left: &T, right: &T, direction: SortDirection) -> std::cmp::Ordering {
    match direction {
        SortDirection::Asc => left.cmp(right),
        SortDirection::Desc => right.cmp(left),
    }
}

fn after_cursor(
    project: &Project,
    value: Option<i64>,
    id: &str,
    sort_key: ProjectSortKey,
    direction: SortDirection,
) -> bool {
    match (sort_key, value) {
        (ProjectSortKey::Position, Some(value)) => {
            compare(&project.position, &value, direction).is_gt()
                || project.position == value
                    && compare(&project.id, &id.to_owned(), direction).is_gt()
        }
        (ProjectSortKey::RecencyAt, Some(value)) => {
            project.recency_at_ms.is_none()
                || compare(&project.recency_at_ms, &Some(value), direction).is_gt()
                || project.recency_at_ms == Some(value)
                    && compare(&project.id, &id.to_owned(), direction).is_gt()
        }
        (_, None) => {
            project.recency_at_ms.is_some()
                || compare(&project.id, &id.to_owned(), direction).is_gt()
        }
    }
}

fn project_cursor(project: &Project, sort_key: ProjectSortKey, direction: SortDirection) -> String {
    if sort_key == ProjectSortKey::Position && direction == SortDirection::Asc {
        return format!("{}|{}", project.position, project.id);
    }
    let (key, value) = match sort_key {
        ProjectSortKey::Position => ("position", project.position.to_string()),
        ProjectSortKey::RecencyAt => (
            "recencyAt",
            project
                .recency_at_ms
                .map_or_else(|| "null".to_owned(), |value| value.to_string()),
        ),
    };
    let direction = match direction {
        SortDirection::Asc => "asc",
        SortDirection::Desc => "desc",
    };
    format!("v1|{key}|{direction}|{value}|{}", project.id)
}

fn parse_project_cursor(
    cursor: &str,
    sort_key: ProjectSortKey,
    direction: SortDirection,
) -> Result<(Option<i64>, String)> {
    let invalid = || anyhow!("invalid project cursor: malformed or mismatched sort anchor");
    if cursor.len() > 128 {
        return Err(invalid());
    }
    let parts: Vec<_> = cursor.split('|').collect();
    let key = match sort_key {
        ProjectSortKey::Position => "position",
        ProjectSortKey::RecencyAt => "recencyAt",
    };
    let order = match direction {
        SortDirection::Asc => "asc",
        SortDirection::Desc => "desc",
    };
    let (value, id) = match parts.as_slice() {
        [value, id] if sort_key == ProjectSortKey::Position && direction == SortDirection::Asc => {
            (*value, *id)
        }
        ["v1", cursor_key, cursor_order, value, id]
            if *cursor_key == key && *cursor_order == order =>
        {
            (*value, *id)
        }
        _ => return Err(invalid()),
    };
    let value = if value == "null" && sort_key == ProjectSortKey::RecencyAt {
        None
    } else {
        let parsed: i64 = value.parse().map_err(|_| invalid())?;
        if parsed.to_string() != value || sort_key == ProjectSortKey::Position && parsed < 0 {
            return Err(invalid());
        }
        Some(parsed)
    };
    let uuid = Uuid::parse_str(id).map_err(|_| invalid())?;
    if uuid.to_string() != id {
        return Err(invalid());
    }
    Ok((value, id.to_owned()))
}

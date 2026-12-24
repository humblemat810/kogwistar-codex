use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use codex_protocol::ThreadId;
use codex_state::{
    PINNED_THREAD_SECTION_ID, PINNED_THREAD_SECTION_NAME, ThreadSection, ThreadSectionAppearance,
    ThreadSectionsPage,
};
use kogwistar_store::{GraphMutation, GraphMutationStore, GraphRecord, GraphScope};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::store::{NODES_TABLE, is_tombstoned, mutation, read_records, scope};
use crate::thread_store::{THREAD_KIND, string_metadata, thread_record_id};

const SECTION_KIND: &str = "codex.thread_section";
const SECTION_RECORD_PREFIX: &str = "codex.thread_section:";
const SECTION_POSITION_GAP: i64 = 1_000_000;

/// Kogwistar-backed mirror of the `StateRuntime` thread-section surface:
/// independently persisted sections, cursor-paginated listings, and gap-based
/// membership ordering. The built-in pinned section is synthesized instead of
/// stored, mirroring the migration-seeded vendor row; it can neither be
/// renamed nor deleted. Membership order mirrors the vendor gap algorithm:
/// appends step by [`SECTION_POSITION_GAP`], inserts split midpoints, and
/// exhausted dense ranks are renumbered before retrying once.
pub struct KogwistarThreadSections<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarThreadSections<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S: GraphMutationStore + 'static> KogwistarThreadSections<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    fn scope(&self) -> GraphScope {
        scope(&self.workspace_id)
    }

    async fn apply(&self, mutations: Vec<GraphMutation>) -> Result<()> {
        self.store.apply_graph_mutations_atomic(mutations).await?;
        Ok(())
    }

    async fn node_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(read_records(self.store.as_ref(), &self.scope(), NODES_TABLE, None).await?)
    }

    async fn thread_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(self
            .node_records()
            .await?
            .into_iter()
            .filter(|record| {
                record.metadata.get("codex_kind").and_then(Value::as_str) == Some(THREAD_KIND)
            })
            .collect())
    }

    async fn section_records(&self) -> Result<Vec<GraphRecord>> {
        Ok(self
            .node_records()
            .await?
            .into_iter()
            .filter(|record| {
                !is_tombstoned(record)
                    && record.metadata.get("codex_kind").and_then(Value::as_str)
                        == Some(SECTION_KIND)
            })
            .collect())
    }

    async fn section_record(&self, id: &str) -> Result<Option<GraphRecord>> {
        let records = read_records(
            self.store.as_ref(),
            &self.scope(),
            NODES_TABLE,
            Some(vec![section_record_id(id)]),
        )
        .await?;
        Ok(records.into_iter().find(|record| !is_tombstoned(record)))
    }

    /// Create a custom section with a stable, server-assigned UUIDv7.
    pub async fn create_thread_section(
        &self,
        name: &str,
        appearance: Option<ThreadSectionAppearance>,
    ) -> Result<ThreadSection> {
        let _guard = self.operation_lock.lock().await;
        let section = ThreadSection {
            id: Uuid::now_v7().to_string(),
            name: name.to_owned(),
            appearance,
        };
        let record = section_record_from_section(&section)?;
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(section)
    }

    /// Rename a custom section without changing its stable identity. The
    /// appearance is three-state: `None` keeps, `Some(None)` clears, and
    /// `Some(Some(_))` replaces.
    pub async fn rename_thread_section(
        &self,
        id: &str,
        name: &str,
        appearance: Option<Option<ThreadSectionAppearance>>,
    ) -> Result<Option<ThreadSection>> {
        if id == PINNED_THREAD_SECTION_ID {
            bail!("built-in pinned thread section cannot be renamed");
        }
        let _guard = self.operation_lock.lock().await;
        let Some(mut record) = self.section_record(id).await? else {
            return Ok(None);
        };
        record.metadata.insert("name".to_owned(), json!(name));
        match appearance {
            None => {}
            Some(None) => {
                record.metadata.remove("appearance");
            }
            Some(Some(appearance)) => {
                record
                    .metadata
                    .insert("appearance".to_owned(), serde_json::to_value(appearance)?);
            }
        }
        let section = section_from_record(&record)?;
        self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
            .await?;
        Ok(Some(section))
    }

    /// Delete a custom section and return its threads to the unsectioned list.
    pub async fn delete_thread_section(&self, id: &str) -> Result<bool> {
        if id == PINNED_THREAD_SECTION_ID {
            bail!("built-in pinned thread section cannot be deleted");
        }
        let _guard = self.operation_lock.lock().await;
        let scope = self.scope();
        let mut mutations = Vec::new();
        for record in self.thread_records().await? {
            if string_metadata(&record, "thread_section_id").as_deref() != Some(id) {
                continue;
            }
            let mut record = record;
            record.metadata.remove("thread_section_id");
            record.metadata.remove("section_position");
            record.metadata.remove("section_entered_at");
            mutations.push(mutation(&scope, "node", "REPLACE", record));
        }
        let deleted = if let Some(mut record) = self.section_record(id).await? {
            record
                .metadata
                .insert("lifecycle_status".to_owned(), json!("tombstoned"));
            mutations.push(mutation(&scope, "node", "TOMBSTONE", record));
            true
        } else {
            false
        };
        if mutations.is_empty() {
            return Ok(false);
        }
        self.apply(mutations).await?;
        Ok(deleted)
    }

    /// Read one independently persisted section by its opaque identifier.
    pub async fn get_thread_section(&self, id: &str) -> Result<Option<ThreadSection>> {
        if id == PINNED_THREAD_SECTION_ID {
            return Ok(Some(pinned_section()));
        }
        let Some(record) = self.section_record(id).await? else {
            return Ok(None);
        };
        Ok(Some(section_from_record(&record)?))
    }

    /// List sections in stable, cursor-paginated identifier order. The limit
    /// is clamped to at least one page item, mirroring the vendor query.
    pub async fn list_thread_sections(
        &self,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<ThreadSectionsPage> {
        let page_size = limit.max(1);
        let mut sections = Vec::new();
        for record in self.section_records().await? {
            sections.push(section_from_record(&record)?);
        }
        // The vendor migration seeds the pinned row, so listings always carry
        // it even when no record was ever written.
        if !sections
            .iter()
            .any(|section| section.id == PINNED_THREAD_SECTION_ID)
        {
            sections.push(pinned_section());
        }
        sections.sort_by(|left, right| left.id.cmp(&right.id));
        if let Some(cursor) = cursor {
            sections.retain(|section| section.id.as_str() > cursor);
        }
        let mut page: Vec<ThreadSection> = sections.into_iter().take(page_size + 1).collect();
        let next_cursor = if page.len() > page_size {
            page.pop();
            page.last().map(|section| section.id.clone())
        } else {
            None
        };
        Ok(ThreadSectionsPage {
            sections: page,
            next_cursor,
        })
    }

    /// Read persisted section ordering for multiple threads in one batch.
    pub async fn get_thread_section_ordering(
        &self,
        thread_ids: &[ThreadId],
    ) -> Result<HashMap<ThreadId, (Option<i64>, Option<DateTime<Utc>>)>> {
        if thread_ids.is_empty() {
            return Ok(HashMap::new());
        }
        let ids: Vec<String> = thread_ids
            .iter()
            .map(|thread_id| thread_record_id(*thread_id))
            .collect();
        let records =
            read_records(self.store.as_ref(), &self.scope(), NODES_TABLE, Some(ids)).await?;
        let mut ordering = HashMap::new();
        for record in records.into_iter().filter(|record| !is_tombstoned(record)) {
            let thread_id = ThreadId::from_string(
                string_metadata(&record, "thread_id")
                    .as_deref()
                    .unwrap_or_default(),
            )?;
            ordering.insert(
                thread_id,
                (
                    record
                        .metadata
                        .get("section_position")
                        .and_then(Value::as_i64),
                    optional_timestamp(&record, "section_entered_at")?,
                ),
            );
        }
        Ok(ordering)
    }

    /// Move a thread into or within a section, or clear its section. Omitting
    /// `before_thread_id` appends the thread to its destination section.
    pub async fn move_thread_to_section(
        &self,
        thread_id: ThreadId,
        section: Option<&str>,
        before_thread_id: Option<ThreadId>,
    ) -> Result<bool> {
        if section.is_none() && before_thread_id.is_some() {
            bail!("before thread cannot be specified without a section");
        }
        let _guard = self.operation_lock.lock().await;
        let records = self.thread_records().await?;
        let Some(mut record) = records
            .iter()
            .find(|record| record.id == thread_record_id(thread_id) && !is_tombstoned(record))
            .cloned()
        else {
            return Ok(false);
        };
        let current_section = string_metadata(&record, "thread_section_id");
        let Some(section) = section else {
            record.metadata.remove("thread_section_id");
            record.metadata.remove("section_position");
            record.metadata.remove("section_entered_at");
            self.apply(vec![mutation(&self.scope(), "node", "REPLACE", record)])
                .await?;
            return Ok(true);
        };
        if self.get_thread_section(section).await?.is_none() {
            bail!("section {section} does not exist");
        }
        if before_thread_id == Some(thread_id) {
            bail!("thread {thread_id} cannot be moved before itself");
        }
        let mut members = Vec::new();
        for member in records.iter().filter(|record| {
            record.metadata.get("codex_kind").and_then(Value::as_str) == Some(THREAD_KIND)
                && !is_tombstoned(record)
                && string_metadata(record, "thread_section_id").as_deref() == Some(section)
        }) {
            members.push(Membership::from_record(member)?);
        }
        if let Some(before) = before_thread_id
            && !members.iter().any(|member| member.thread_id == before)
        {
            bail!("before thread {before} is not in section {section}");
        }
        let mut renumbered = false;
        let position = loop {
            let candidate = if let Some(before) = before_thread_id {
                let upper = members
                    .iter()
                    .find(|member| member.thread_id == before)
                    .and_then(|member| member.position)
                    .expect("before membership was validated");
                let lower = members
                    .iter()
                    .filter(|member| member.thread_id != thread_id)
                    .filter_map(|member| member.position)
                    .filter(|position| *position < upper)
                    .max();
                match lower {
                    Some(lower) if i128::from(upper) - i128::from(lower) > 1 => {
                        let midpoint =
                            i128::from(lower) + (i128::from(upper) - i128::from(lower)) / 2;
                        Some(i64::try_from(midpoint).unwrap_or(i64::MAX))
                    }
                    Some(_) => None,
                    None if upper > 1 => Some(upper / 2),
                    None => None,
                }
            } else {
                members
                    .iter()
                    .filter(|member| member.thread_id != thread_id)
                    .filter_map(|member| member.position)
                    .max()
                    .unwrap_or_default()
                    .checked_add(SECTION_POSITION_GAP)
            };
            if let Some(position) = candidate {
                break position;
            }
            if renumbered {
                bail!("section {section} has no remaining thread positions");
            }
            renumber(&mut members, thread_id);
            renumbered = true;
        };
        let scope = self.scope();
        let mut mutations = Vec::new();
        if renumbered {
            for member in members
                .iter()
                .filter(|member| member.thread_id != thread_id)
            {
                mutations.push(mutation(&scope, "node", "REPLACE", member.record.clone()));
            }
        }
        if current_section.as_deref() == Some(section) {
            record
                .metadata
                .insert("section_position".to_owned(), json!(position));
        } else {
            record
                .metadata
                .insert("thread_section_id".to_owned(), json!(section));
            record
                .metadata
                .insert("section_position".to_owned(), json!(position));
            record.metadata.insert(
                "section_entered_at".to_owned(),
                json!(Utc::now().to_rfc3339()),
            );
        }
        mutations.push(mutation(&scope, "node", "REPLACE", record));
        self.apply(mutations).await?;
        Ok(true)
    }
}

/// One persisted thread membership in a section, carrying the record so a
/// renumber can be applied atomically with the move.
struct Membership {
    thread_id: ThreadId,
    record: GraphRecord,
    position: Option<i64>,
}

impl Membership {
    fn from_record(record: &GraphRecord) -> Result<Self> {
        Ok(Self {
            thread_id: ThreadId::from_string(
                string_metadata(record, "thread_id")
                    .as_deref()
                    .unwrap_or_default(),
            )
            .context("thread record carries an invalid thread id")?,
            position: record
                .metadata
                .get("section_position")
                .and_then(Value::as_i64),
            record: record.clone(),
        })
    }
}

/// Mirror of the vendor renumber: ranks are assigned over the section members
/// except the moved thread, ordered by persisted position then identifier,
/// each step [`SECTION_POSITION_GAP`].
fn renumber(members: &mut [Membership], moved: ThreadId) {
    members.sort_by(|left, right| {
        left.position
            .unwrap_or(i64::MIN)
            .cmp(&right.position.unwrap_or(i64::MIN))
            .then_with(|| left.thread_id.to_string().cmp(&right.thread_id.to_string()))
    });
    let mut rank = 0_i64;
    for member in members.iter_mut() {
        if member.thread_id == moved {
            continue;
        }
        rank += 1;
        member.position = Some(rank * SECTION_POSITION_GAP);
        member
            .record
            .metadata
            .insert("section_position".to_owned(), json!(member.position));
    }
}

fn section_record_id(id: &str) -> String {
    format!("{SECTION_RECORD_PREFIX}{id}")
}

fn pinned_section() -> ThreadSection {
    ThreadSection {
        id: PINNED_THREAD_SECTION_ID.to_owned(),
        name: PINNED_THREAD_SECTION_NAME.to_owned(),
        appearance: None,
    }
}

fn section_record_from_section(section: &ThreadSection) -> Result<GraphRecord> {
    let mut entries = vec![
        ("codex_kind".to_owned(), json!(SECTION_KIND)),
        ("name".to_owned(), json!(section.name)),
    ];
    if let Some(appearance) = &section.appearance {
        entries.push(("appearance".to_owned(), serde_json::to_value(appearance)?));
    }
    Ok(GraphRecord {
        id: section_record_id(&section.id),
        document: None,
        metadata: entries.into_iter().collect(),
        embedding: None,
    })
}

fn section_from_record(record: &GraphRecord) -> Result<ThreadSection> {
    let id = record
        .id
        .strip_prefix(SECTION_RECORD_PREFIX)
        .with_context(|| format!("graph record {} is not a thread section", record.id))?
        .to_owned();
    let name =
        string_metadata(record, "name").context("thread section record is missing its name")?;
    let appearance = match record.metadata.get("appearance") {
        Some(value) => Some(
            serde_json::from_value(value.clone())
                .with_context(|| format!("graph record {} has invalid appearance", record.id))?,
        ),
        None => None,
    };
    Ok(ThreadSection {
        id,
        name,
        appearance,
    })
}

fn optional_timestamp(record: &GraphRecord, key: &str) -> Result<Option<DateTime<Utc>>> {
    let Some(value) = string_metadata(record, key) else {
        return Ok(None);
    };
    Ok(Some(
        DateTime::parse_from_rfc3339(&value)
            .with_context(|| format!("thread record {} has invalid {key}", record.id))?
            .with_timezone(&Utc),
    ))
}

/// Resolve one section for the thread store's metadata projection. The pinned
/// identity is synthesized so listings and reads never depend on a seeded row.
pub(crate) async fn read_thread_section<S: GraphMutationStore + ?Sized>(
    store: &S,
    scope: &GraphScope,
    id: &str,
) -> Result<Option<ThreadSection>> {
    if id == PINNED_THREAD_SECTION_ID {
        return Ok(Some(pinned_section()));
    }
    let records =
        read_records(store, scope, NODES_TABLE, Some(vec![section_record_id(id)])).await?;
    match records.into_iter().find(|record| !is_tombstoned(record)) {
        Some(record) => Ok(Some(section_from_record(&record)?)),
        None => Ok(None),
    }
}

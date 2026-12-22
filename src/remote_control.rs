use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Result, bail};
use codex_state::RemoteControlEnrollmentRecord;
use kogwistar_store::{
    EventWriteStore, NamedProjectionWrite, NewEntityEvent, ProjectionWriteStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

const PROJECTION_KEY: &str = "remote_control_state";

/// Kogwistar-backed mirror of the `StateRuntime` remote-control enrollment
/// surface. The enrollment key is `(websocket_url, account_id,
/// app_server_client_name)` with a missing client name stored as the empty
/// key, exactly like the upstream SQLite lookup. Upsert conflicts update the
/// server identity fields and preserve the stored enabled flag.
pub struct KogwistarRemoteControl<S> {
    store: Arc<S>,
    workspace_id: String,
    operation_lock: Arc<Mutex<()>>,
}

impl<S> Clone for KogwistarRemoteControl<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            workspace_id: self.workspace_id.clone(),
            operation_lock: Arc::clone(&self.operation_lock),
        }
    }
}

impl<S: EventWriteStore + ProjectionWriteStore + 'static> KogwistarRemoteControl<S> {
    pub fn new(store: Arc<S>, workspace_id: impl Into<String>) -> Self {
        Self {
            store,
            workspace_id: workspace_id.into(),
            operation_lock: Arc::new(Mutex::new(())),
        }
    }

    pub async fn get_remote_control_enrollment(
        &self,
        websocket_url: &str,
        account_id: &str,
        app_server_client_name: Option<&str>,
    ) -> Result<Option<RemoteControlEnrollmentRecord>> {
        Ok(self
            .fold()
            .await?
            .get(&enrollment_key(
                websocket_url,
                account_id,
                app_server_client_name,
            ))
            .cloned())
    }

    pub async fn upsert_remote_control_enrollment(
        &self,
        enrollment: &RemoteControlEnrollmentRecord,
    ) -> Result<()> {
        let _guard = self.operation_lock.lock().await;
        let expected_checkpoint = self.checkpoint().await?;
        self.append(
            "enrollment.upsert",
            serde_json::to_value(EnrollmentWire::from_record(enrollment))?,
        )
        .await?;
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq).await
    }

    /// Returns the number of enrollments updated, mirroring the upstream
    /// `rows_affected` result.
    pub async fn set_remote_control_enabled(
        &self,
        websocket_url: &str,
        account_id: &str,
        app_server_client_name: Option<&str>,
        remote_control_enabled: bool,
    ) -> Result<u64> {
        let key = enrollment_key(websocket_url, account_id, app_server_client_name);
        let _guard = self.operation_lock.lock().await;
        let existed = self.fold().await?.contains_key(&key);
        let expected_checkpoint = self.checkpoint().await?;
        self.append(
            "enrollment.enabled",
            serde_json::to_value(EnabledWire {
                websocket_url: websocket_url.to_owned(),
                account_id: account_id.to_owned(),
                app_server_client_name: app_server_client_name.map(str::to_owned),
                remote_control_enabled,
            })?,
        )
        .await?;
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq)
            .await?;
        Ok(u64::from(existed))
    }

    /// Returns the number of enrollments deleted, mirroring the upstream
    /// `rows_affected` result.
    pub async fn delete_remote_control_enrollment(
        &self,
        websocket_url: &str,
        account_id: &str,
        app_server_client_name: Option<&str>,
    ) -> Result<u64> {
        let key = enrollment_key(websocket_url, account_id, app_server_client_name);
        let _guard = self.operation_lock.lock().await;
        let existed = self.fold().await?.contains_key(&key);
        let expected_checkpoint = self.checkpoint().await?;
        self.append(
            "enrollment.delete",
            serde_json::to_value(KeyWire {
                websocket_url: websocket_url.to_owned(),
                account_id: account_id.to_owned(),
                app_server_client_name: app_server_client_name.map(str::to_owned),
            })?,
        )
        .await?;
        let latest_seq = self.store.latest_event_seq(&self.namespace()).await?;
        self.write_checkpoint(expected_checkpoint, latest_seq)
            .await?;
        Ok(u64::from(existed))
    }

    pub async fn checkpoint_seq(&self) -> Result<Option<i64>> {
        Ok(self
            .store
            .named_projection(&self.namespace(), PROJECTION_KEY)
            .await?
            .map(|projection| projection.last_authoritative_seq))
    }

    async fn fold(
        &self,
    ) -> Result<BTreeMap<(String, String, String), RemoteControlEnrollmentRecord>> {
        let mut enrollments: BTreeMap<(String, String, String), RemoteControlEnrollmentRecord> =
            BTreeMap::new();
        for event in self
            .store
            .replay_events(&self.namespace(), 0, usize::MAX)
            .await?
        {
            match event.op.as_str() {
                "enrollment.upsert" => {
                    let wire: EnrollmentWire = serde_json::from_value(event.payload)?;
                    let key = enrollment_key(
                        &wire.websocket_url,
                        &wire.account_id,
                        wire.app_server_client_name.as_deref(),
                    );
                    if let Some(existing) = enrollments.get_mut(&key) {
                        existing.server_id = wire.server_id;
                        existing.environment_id = wire.environment_id;
                        existing.server_name = wire.server_name;
                    } else {
                        enrollments.insert(
                            key,
                            RemoteControlEnrollmentRecord {
                                websocket_url: wire.websocket_url,
                                account_id: wire.account_id,
                                app_server_client_name: wire.app_server_client_name,
                                server_id: wire.server_id,
                                environment_id: wire.environment_id,
                                server_name: wire.server_name,
                                remote_control_enabled: wire.remote_control_enabled,
                            },
                        );
                    }
                }
                "enrollment.enabled" => {
                    let wire: EnabledWire = serde_json::from_value(event.payload)?;
                    let key = enrollment_key(
                        &wire.websocket_url,
                        &wire.account_id,
                        wire.app_server_client_name.as_deref(),
                    );
                    if let Some(record) = enrollments.get_mut(&key) {
                        record.remote_control_enabled = Some(wire.remote_control_enabled);
                    }
                }
                "enrollment.delete" => {
                    let wire: KeyWire = serde_json::from_value(event.payload)?;
                    let key = enrollment_key(
                        &wire.websocket_url,
                        &wire.account_id,
                        wire.app_server_client_name.as_deref(),
                    );
                    enrollments.remove(&key);
                }
                operation => bail!("unknown remote-control event operation {operation}"),
            }
        }
        Ok(enrollments)
    }

    async fn append(&self, operation: &str, payload: Value) -> Result<()> {
        self.store
            .append_entity_event(
                &self.namespace(),
                NewEntityEvent {
                    event_id: Uuid::new_v4().to_string(),
                    entity_kind: "codex.remote_control".to_owned(),
                    entity_id: self.workspace_id.clone(),
                    op: operation.to_owned(),
                    payload,
                },
            )
            .await?;
        Ok(())
    }

    async fn checkpoint(&self) -> Result<Option<(i64, i64)>> {
        Ok(self
            .store
            .named_projection(&self.namespace(), PROJECTION_KEY)
            .await?
            .map(|projection| {
                (
                    projection.last_authoritative_seq,
                    projection.last_materialized_seq,
                )
            }))
    }

    async fn write_checkpoint(
        &self,
        expected_checkpoint: Option<(i64, i64)>,
        event_seq: i64,
    ) -> Result<()> {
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
                    payload: serde_json::from_value(json!({"last_seq": event_seq}))?,
                    last_authoritative_seq: event_seq,
                    last_materialized_seq: event_seq,
                    projection_schema_version: 1,
                    materialization_status: "materialized".to_owned(),
                },
            )
            .await?;
        if !updated {
            bail!("remote-control projection changed concurrently");
        }
        Ok(())
    }

    fn namespace(&self) -> String {
        format!("codex.remote_control:{}", self.workspace_id)
    }
}

fn enrollment_key(
    websocket_url: &str,
    account_id: &str,
    app_server_client_name: Option<&str>,
) -> (String, String, String) {
    (
        websocket_url.to_owned(),
        account_id.to_owned(),
        app_server_client_name.unwrap_or_default().to_owned(),
    )
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct EnrollmentWire {
    websocket_url: String,
    account_id: String,
    app_server_client_name: Option<String>,
    server_id: String,
    environment_id: String,
    server_name: String,
    remote_control_enabled: Option<bool>,
}

impl EnrollmentWire {
    fn from_record(record: &RemoteControlEnrollmentRecord) -> Self {
        Self {
            websocket_url: record.websocket_url.clone(),
            account_id: record.account_id.clone(),
            app_server_client_name: record.app_server_client_name.clone(),
            server_id: record.server_id.clone(),
            environment_id: record.environment_id.clone(),
            server_name: record.server_name.clone(),
            remote_control_enabled: record.remote_control_enabled,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct EnabledWire {
    websocket_url: String,
    account_id: String,
    app_server_client_name: Option<String>,
    remote_control_enabled: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct KeyWire {
    websocket_url: String,
    account_id: String,
    app_server_client_name: Option<String>,
}

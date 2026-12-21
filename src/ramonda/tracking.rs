//! Process-wide, active-chateau freshness coordination. No vehicle work is
//! performed while the revision mutex is held.
use catenary::aspen::lib::connection_manager::AspenClientManager;
use catenary::aspen::lib::{
    AspenChateauCache, AspenRpcClient, ChateauRealtimeRevision, spawn_aspen_client_from_ip,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::{Duration, Instant},
};
use tarpc::context;

type RevisionCache = tokio::sync::Mutex<Option<(Instant, Option<ChateauRealtimeRevision>)>>;
pub type Coordinator = Arc<RevisionCache>;
static ACTIVE: OnceLock<Mutex<HashMap<String, Weak<RevisionCache>>>> = OnceLock::new();

pub fn coordinator(chateau: &str) -> Coordinator {
    let mut active = ACTIVE.get_or_init(Default::default).lock().unwrap();
    active.retain(|_, value| value.strong_count() > 0);
    if let Some(existing) = active.get(chateau).and_then(Weak::upgrade) {
        return existing;
    }
    let new = Arc::new(tokio::sync::Mutex::new(None));
    active.insert(chateau.to_owned(), Arc::downgrade(&new));
    new
}

pub async fn client(
    chateau: &str,
    cache: &AspenChateauCache,
    manager: &AspenClientManager,
) -> Option<AspenRpcClient> {
    let socket = cache.get(chateau)?.socket;
    if let Some(client) = manager.get_client(socket).await {
        return Some(client);
    }
    let client = spawn_aspen_client_from_ip(&socket).await.ok()?;
    manager.insert_client(socket, client.clone()).await;
    Some(client)
}

pub async fn revision(
    coordinator: Coordinator,
    chateau: &str,
    cache: &AspenChateauCache,
    manager: &AspenClientManager,
) -> Option<ChateauRealtimeRevision> {
    let mut state = coordinator.lock().await;
    if let Some((checked, value)) = *state {
        if checked.elapsed() < Duration::from_millis(290) {
            return value;
        }
    }
    let value = tokio::time::timeout(Duration::from_millis(250), async {
        client(chateau, cache, manager)
            .await?
            .chateau_realtime_revision(context::current(), chateau.to_owned())
            .await
            .ok()
            .flatten()
    })
    .await
    .ok()
    .flatten();
    *state = Some((Instant::now(), value));
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn active_chateaux_share_coordinator_but_are_isolated() {
        let a = coordinator("test-shared");
        let b = coordinator("test-shared");
        let c = coordinator("test-other");
        assert!(Arc::ptr_eq(&a, &b));
        assert!(!Arc::ptr_eq(&a, &c));
    }
}

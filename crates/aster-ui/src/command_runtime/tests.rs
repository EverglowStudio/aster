//! Real storage and authenticated Connect contracts. The Codex subprocess is
//! the existing synthetic the typed conversation API protocol fixture, not an installed model run.
use super::*;
use aster_client::{
    execution::command::{CommandEnvelope, CommandStatus},
    outgoing::OutboxLoad,
};
use futures::StreamExt;
use std::{sync::Arc, time::Duration};
use weft_core::{client::Client, service::Owner};

#[cfg(feature = "command-runtime-cloud-contracts")]
mod cloud;
mod fixture;
mod lifecycle;
mod local;
mod network;
#[path = "../../../aster-core/tests/support/mod.rs"]
mod sync;

use fixture::*;

const WORKSPACE: &str = "mobile-command-contract";
const WAIT: Duration = Duration::from_secs(15);

async fn entry(
    actions: &RuntimeActions,
    id: &str,
    predicate: impl Fn(&OutboxEntry) -> bool,
) -> OutboxEntry {
    tokio::time::timeout(WAIT, async {
        let mut changes = actions.watch();
        loop {
            let state = changes
                .next()
                .await
                .expect("runtime ended before expected entry")
                .unwrap();
            assert!(
                state.failure.is_none(),
                "runtime background failure: {:?}",
                state.failure
            );
            if let Some(value) = actions.query(id.to_owned()).await.unwrap()
                && predicate(&value)
            {
                return value;
            }
            assert!(!state.closed);
        }
    })
    .await
    .expect("durable command deadline")
}

async fn prepared(mobile: &Mobile, id: &str) -> CommandEnvelope {
    entry(&mobile.actions, id, |entry| {
        entry.payload == PayloadAvailability::Retained
    })
    .await;
    let OutboxLoad::Prepared(envelope) = mobile.runtime.inner.store.load(id).await.unwrap() else {
        panic!("original prepared envelope was not retained")
    };
    *envelope
}

async fn live(actions: &RuntimeActions) -> RuntimeLive {
    tokio::time::timeout(WAIT, async {
        let mut changes = actions.watch();
        while let Some(state) = changes.next().await {
            let state = state.unwrap();
            assert!(state.failure.is_none());
            if let Some(live) = state.live {
                return live;
            }
        }
        panic!("runtime ended before a live owner observation")
    })
    .await
    .unwrap()
}

async fn status(actions: &RuntimeActions, id: &str, expected: CommandStatus) -> OutboxEntry {
    entry(actions, id, |value| {
        value
            .owner
            .as_ref()
            .is_some_and(|owner| owner.status == expected)
    })
    .await
}

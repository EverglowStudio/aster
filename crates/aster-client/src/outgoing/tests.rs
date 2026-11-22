use super::*;
use crate::execution::command::*;
use aster_codex_protocol::{Generation, TurnTarget};
use std::{sync::Arc, time::Duration};
use weft_core::{
    ErrorCode,
    relay::{RelayCommand, RelayTarget},
    service::Owner,
};

mod facts;
mod preparation;
mod transactions;

const WORKSPACE: &str = "outgoing-tests";
const WAIT: Duration = Duration::from_secs(10);

async fn open(url: &str) -> (Arc<Owner>, OutgoingStore) {
    let owner = Owner::open(url).await.unwrap();
    OutgoingStore::initialize(owner.clone()).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    (owner, outgoing)
}

fn target(node: &str) -> RelayTarget {
    RelayTarget {
        app_id: "aster".into(),
        workspace_id: WORKSPACE.into(),
        node_id: node.into(),
    }
}

fn create(id: &str) -> CommandEnvelope {
    envelope(id, Command::CreateTask { model: None })
}

fn envelope(id: &str, command: Command) -> CommandEnvelope {
    CommandEnvelope::new(
        WORKSPACE.into(),
        "execution-node".into(),
        id.into(),
        CommandPayload {
            conversation_id: "conversation".into(),
            command,
        },
    )
    .unwrap()
}

fn preparation() -> Preparation {
    Preparation::CreateTask {
        title: "Local task".into(),
        project_id: "project".into(),
        model: None,
    }
}

fn turn() -> TurnTarget {
    TurnTarget {
        generation: serde_json::from_str::<Generation>("\"019b76da-a800-720b-9c86-a476795b1888\"")
            .unwrap(),
        thread_id: "thread".into(),
        turn_id: "turn".into(),
    }
}

fn receipt(identity: &RelayCommand, revision: u64, status: CommandStatus) -> CommandReceipt {
    CommandReceipt {
        command_id: identity.command_id.clone(),
        digest: identity.digest.clone(),
        conversation_id: Some("conversation".into()),
        accepted_sequence: 1,
        revision,
        status,
        failure: None,
        thread_id: None,
        turn_id: None,
        generation: None,
        publication_pending: false,
    }
}

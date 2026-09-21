use super::*;
use aster_codex_protocol::{Answer, CommandDecision, RequestId, ServerRequestToken};
use std::collections::BTreeMap;
use weft_core::relay::AcknowledgeRelay;
use weft_storage::sea_orm::EntityTrait;

#[tokio::test]
async fn answers_approvals_and_untrusted_error_details_never_enter_sqlite() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("private.db").display());
    let (owner, outgoing) = open(&url).await;
    let secret = "synthetic-answer-that-must-never-enter-the-database";
    let token = ServerRequestToken {
        generation: turn().generation,
        request_id: RequestId::String("request".into()),
        thread_id: "thread".into(),
        turn_id: "turn".into(),
        item_id: "item".into(),
        ordinal: 1,
    };
    let input = envelope(
        "input",
        Command::RespondInput {
            token: token.clone(),
            answers: BTreeMap::from([(
                "question".into(),
                Answer {
                    answers: vec![secret.into()],
                },
            )]),
        },
    );
    let approval = envelope(
        "approval",
        Command::RespondApproval {
            token,
            response: ApprovalResponse::Command(CommandDecision::AcceptWithExecpolicyAmendment {
                execpolicy_amendment: vec![secret.into()],
            }),
        },
    );
    for original in [&input, &approval] {
        assert_eq!(
            outgoing.enqueue(original.clone()).await.unwrap().payload,
            PayloadAvailability::NotRetained
        );
        assert!(matches!(
            outgoing.load(&original.identity.command_id).await.unwrap(),
            OutboxLoad::PayloadUnavailable
        ));
        outgoing
            .mark_attempt(original.identity.clone())
            .await
            .unwrap();
        let error = ConnectError::unavailable(secret).with_detail(connectrpc::ErrorDetail {
            type_url: secret.into(),
            value: Some(secret.into()),
            debug: Some(serde_json::json!({"secret": secret})),
        });
        let state = outgoing
            .record_attempt_error(original.identity.clone(), error)
            .await
            .unwrap();
        assert_eq!(state.delivery, DeliveryState::Uncertain);
        let error = state.error.unwrap();
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert!(!error.message.unwrap().contains(secret) && error.details.is_empty());
        assert!(state.owner.is_none() && state.relay.is_none());
    }
    let mut changed = input.payload.clone();
    let Command::RespondInput { answers, .. } = &mut changed.command else {
        unreachable!()
    };
    answers
        .get_mut("question")
        .unwrap()
        .answers
        .push("changed".into());
    let changed = CommandEnvelope::new(
        WORKSPACE.into(),
        "execution-node".into(),
        "input".into(),
        changed,
    )
    .unwrap();
    assert_eq!(
        outgoing.enqueue(changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    owner
        .storage(|store| {
            Box::pin(async move {
                assert!(
                    super::super::entities::content::Entity::find()
                        .all(store.connection())
                        .await
                        .map_err(database)?
                        .is_empty()
                );
                Ok(())
            })
        })
        .await
        .unwrap();
    owner.close().await.unwrap();
    for path in std::fs::read_dir(temp.path()).unwrap() {
        let path = path.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(path).unwrap();
            assert!(
                !bytes
                    .windows(secret.len())
                    .any(|window| window == secret.as_bytes())
            );
        }
    }
    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    assert!(matches!(
        outgoing.load("input").await.unwrap(),
        OutboxLoad::PayloadUnavailable
    ));
    assert_eq!(
        outgoing.query("input").await.unwrap().unwrap().identity(),
        Some(input.identity.clone())
    );
    let owner_result = receipt(&input.identity, 1, CommandStatus::Completed);
    let recorded = outgoing
        .record_owner(input.identity, owner_result.clone(), None)
        .await
        .unwrap();
    assert_eq!(recorded.owner, Some(owner_result));
    assert_eq!(recorded.payload, PayloadAvailability::NotRetained);
    assert!(
        outgoing
            .request_withdraw("approval")
            .await
            .unwrap()
            .withdraw_requested
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn typed_wait_relay_ack_and_original_owner_withdrawal_are_independent_facts() {
    let (owner, outgoing) = open("sqlite::memory:").await;
    let original = create("facts");
    outgoing.enqueue(original.clone()).await.unwrap();
    outgoing
        .mark_attempt(original.identity.clone())
        .await
        .unwrap();
    let wait = outgoing
        .record_attempt_error(
            original.identity.clone(),
            crate::execution::input_not_ready(),
        )
        .await
        .unwrap();
    assert_eq!(wait.delivery, DeliveryState::InputNotReady);
    assert!(wait.owner.is_none() && wait.relay.is_none());
    assert!(crate::execution::is_input_not_ready(
        wait.error.as_ref().unwrap()
    ));
    let plain = outgoing
        .record_attempt_error(
            original.identity.clone(),
            ConnectError::failed_precondition("execution input is not ready"),
        )
        .await
        .unwrap();
    assert_eq!(plain.delivery, DeliveryState::Uncertain);
    assert!(!crate::execution::is_input_not_ready(
        plain.error.as_ref().unwrap()
    ));
    // Real relay receipts from the same platform Store, not fabricated success bits.
    let relay = owner
        .relay_submit(original.to_relay().unwrap())
        .await
        .unwrap();
    outgoing.record_relay(relay.clone()).await.unwrap();
    let ack = owner
        .relay_acknowledge(AcknowledgeRelay {
            command: original.identity.clone(),
            revision: relay.revision,
        })
        .await
        .unwrap();
    let acknowledged = outgoing.record_relay(ack.clone()).await.unwrap();
    assert_eq!(acknowledged.relay, Some(ack.clone()));
    assert!(acknowledged.owner.is_none());
    assert_eq!(acknowledged.payload, PayloadAvailability::Retained);
    // Late pre-ACK observations cannot erase the actual ACK.
    assert_eq!(outgoing.record_relay(relay).await.unwrap().relay, Some(ack));
    outgoing.request_withdraw("facts").await.unwrap();
    let relay_withdrawn = owner
        .relay_withdraw(original.identity.clone())
        .await
        .unwrap();
    let state = outgoing
        .record_relay(relay_withdrawn.clone())
        .await
        .unwrap();
    assert!(state.withdraw_requested && state.owner.is_none() && state.withdrawal.is_none());
    assert_eq!(state.relay, Some(relay_withdrawn));
    let running = receipt(&original.identity, 2, CommandStatus::Running);
    let original_decision = Withdrawal::TooLate(running.clone());
    let state = outgoing
        .record_owner(
            original.identity.clone(),
            running.clone(),
            Some(original_decision),
        )
        .await
        .unwrap();
    assert_eq!(state.owner, Some(running.clone()));
    assert!(matches!(state.withdrawal, Some(Withdrawal::TooLate(value)) if value == running));
    let completed = receipt(&original.identity, 3, CommandStatus::Completed);
    let state = outgoing
        .record_owner(original.identity.clone(), completed.clone(), None)
        .await
        .unwrap();
    assert_eq!(state.owner, Some(completed.clone()));
    assert!(matches!(state.withdrawal, Some(Withdrawal::TooLate(value)) if value == running));
    assert_eq!(
        outgoing
            .record_owner(original.identity.clone(), running.clone(), None)
            .await
            .unwrap()
            .owner,
        Some(completed)
    );
    assert!(
        outgoing
            .pending_page(0, 8)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let conflict = receipt(&original.identity, 3, CommandStatus::Failed);
    assert_eq!(
        outgoing
            .record_owner(original.identity, conflict, None)
            .await
            .unwrap_err()
            .code,
        ErrorCode::Aborted
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn terminal_then_withdrawal_stays_pending_until_owner_decision_after_reopen() {
    terminal_withdrawal_reopens(false).await;
}

#[tokio::test]
async fn withdrawal_then_terminal_stays_pending_until_owner_decision_after_reopen() {
    terminal_withdrawal_reopens(true).await;
}

async fn assert_pending_withdrawal(
    outgoing: &OutgoingStore,
    identity: &RelayCommand,
    latest: &CommandReceipt,
    sequence: u64,
) {
    let page = outgoing.pending_page(0, 1).await.unwrap();
    assert_eq!(page.entries.len(), 1);
    assert!(!page.has_more);
    assert_eq!(page.through, sequence);
    let entry = &page.entries[0];
    assert_eq!(entry.identity().as_ref(), Some(identity));
    assert_eq!(entry.sequence, sequence);
    assert_eq!(entry.owner.as_ref(), Some(latest));
    assert!(entry.withdraw_requested && entry.withdrawal.is_none());
    assert_eq!(entry.payload, PayloadAvailability::Released);
    assert!(matches!(
        outgoing.load(&identity.command_id).await.unwrap(),
        OutboxLoad::WithdrawalRequested
    ));
}

/// Real on-disk SQLite recovery with canonical supplied owner facts; this does
/// not substitute a terminal status for the owner's separate withdrawal result.
async fn terminal_withdrawal_reopens(withdraw_first: bool) {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("withdrawal.db").display());
    let (owner, outgoing) = open(&url).await;
    let original = create("terminal-withdrawal");
    let queued = outgoing.enqueue(original.clone()).await.unwrap();
    let completed = receipt(&original.identity, 3, CommandStatus::Completed);
    assert!(completed.status.terminal() && !completed.publication_pending);
    if withdraw_first {
        let intent = outgoing
            .request_withdraw(&original.identity.command_id)
            .await
            .unwrap();
        assert!(intent.withdraw_requested && intent.withdrawal.is_none());
        assert!(intent.owner.is_none());
    }
    let terminal = outgoing
        .record_owner(original.identity.clone(), completed.clone(), None)
        .await
        .unwrap();
    assert_eq!(terminal.owner, Some(completed.clone()));
    assert!(terminal.withdrawal.is_none());
    if !withdraw_first {
        assert!(
            outgoing
                .pending_page(0, 1)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        outgoing
            .request_withdraw(&original.identity.command_id)
            .await
            .unwrap();
    }
    assert_pending_withdrawal(&outgoing, &original.identity, &completed, queued.sequence).await;
    owner.close().await.unwrap();
    drop(outgoing);
    drop(owner);

    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    assert_pending_withdrawal(&outgoing, &original.identity, &completed, queued.sequence).await;
    // Ordinary terminal observations must neither manufacture TooLate nor
    // remove the persisted work before an explicit owner decision arrives.
    outgoing
        .record_owner(original.identity.clone(), completed.clone(), None)
        .await
        .unwrap();
    assert_pending_withdrawal(&outgoing, &original.identity, &completed, queued.sequence).await;

    // In the intent-first ordering, the owner's earlier Running/TooLate reply
    // arrives after its newer Completed receipt. Preserve both original facts.
    let decision_receipt = if withdraw_first {
        receipt(&original.identity, 2, CommandStatus::Running)
    } else {
        completed.clone()
    };
    let decided = outgoing
        .record_owner(
            original.identity.clone(),
            decision_receipt.clone(),
            Some(Withdrawal::TooLate(decision_receipt.clone())),
        )
        .await
        .unwrap();
    assert_eq!(decided.owner, Some(completed.clone()));
    assert!(
        matches!(decided.withdrawal, Some(Withdrawal::TooLate(value)) if value == decision_receipt)
    );
    assert!(
        outgoing
            .pending_page(0, 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    // A repeated local intent or ordinary receipt cannot erase the decision
    // or re-enqueue a fully adjudicated terminal command.
    outgoing
        .request_withdraw(&original.identity.command_id)
        .await
        .unwrap();
    outgoing
        .record_owner(original.identity.clone(), completed.clone(), None)
        .await
        .unwrap();
    assert!(
        outgoing
            .pending_page(0, 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    owner.close().await.unwrap();
    drop(outgoing);
    drop(owner);

    let owner = Owner::open_existing(&url).await.unwrap();
    let outgoing = OutgoingStore::open(owner.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let restored = outgoing
        .query(&original.identity.command_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(restored.identity(), Some(original.identity));
    assert_eq!(restored.sequence, queued.sequence);
    assert_eq!(restored.owner, Some(completed));
    assert!(restored.withdraw_requested);
    assert!(
        matches!(restored.withdrawal, Some(Withdrawal::TooLate(value)) if value == decision_receipt)
    );
    assert!(
        outgoing
            .pending_page(0, 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn bounded_header_recovery_keeps_unavailable_payloads_and_live_pending_facts() {
    let (owner, outgoing) = open("sqlite::memory:").await;
    for number in 0..70 {
        let original = create(&format!("command-{number}"));
        outgoing.enqueue(original.clone()).await.unwrap();
        if number % 2 == 0 {
            let result = receipt(&original.identity, 1, CommandStatus::Completed);
            outgoing
                .record_owner(original.identity, result, None)
                .await
                .unwrap();
        }
    }
    let page = outgoing.page(0, MAX_PAGE).await.unwrap();
    assert!(page.has_more && page.entries.len() <= MAX_PAGE as usize);
    let mut cursor = 0;
    let mut sequences = vec![];
    loop {
        let page = outgoing.page(cursor, 9).await.unwrap();
        assert!(page.entries.len() <= 9);
        for entry in &page.entries {
            assert!(entry.sequence > cursor);
            sequences.push(entry.sequence);
        }
        cursor = page.through;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(sequences, (1..=70).collect::<Vec<_>>());
    let empty = outgoing.page(cursor, 9).await.unwrap();
    assert!(empty.entries.is_empty() && !empty.has_more);
    assert_eq!(empty.through, cursor);
    let pending = outgoing.pending_page(0, MAX_PAGE).await.unwrap();
    assert_eq!(pending.entries.len(), 35);
    assert!(pending.entries.iter().all(|entry| entry.owner.is_none()));
    assert_eq!(
        outgoing.page(0, 0).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        outgoing.page(0, MAX_PAGE + 1).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        outgoing.page(u64::MAX, 1).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    // The independent workspace cannot see or overwrite these command identities.
    let other = OutgoingStore::open(owner.clone(), "other-workspace".into())
        .await
        .unwrap();
    assert!(other.page(0, 8).await.unwrap().entries.is_empty());
    assert_eq!(
        other.enqueue(create("command-0")).await.unwrap_err().code,
        ErrorCode::PermissionDenied
    );
    owner.close().await.unwrap();
}

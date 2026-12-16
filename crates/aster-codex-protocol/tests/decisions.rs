use aster_codex_protocol::{CommandApproval, CommandDecision::*};

#[test]
fn visible_command_choices_match_the_owner_even_when_the_offer_is_empty() {
    let mut request: CommandApproval = serde_json::from_value(serde_json::json!({
        "threadId": "thread", "turnId": "turn", "itemId": "item", "startedAtMs": 1,
        "proposedExecpolicyAmendment": ["read"],
        "proposedNetworkPolicyAmendments": [{"host": "localhost", "action": "deny"}]
    }))
    .unwrap();
    let amendment = AcceptWithExecpolicyAmendment {
        execpolicy_amendment: vec!["read".into()],
    };
    let network = ApplyNetworkPolicyAmendment {
        network_policy_amendment: request.proposed_network_policy_amendments.as_ref().unwrap()[0]
            .clone(),
    };
    let expected = vec![
        Accept,
        AcceptForSession,
        Decline,
        Cancel,
        amendment.clone(),
        network,
    ];
    assert_eq!(request.decisions(), expected);
    assert!(expected.iter().all(|choice| request.allows(choice)));

    request.available_decisions = Some(vec![Decline]);
    assert_eq!(request.decisions(), [Decline]);
    assert!(request.allows(&Decline));
    assert!(!request.allows(&amendment));
    request.available_decisions = Some(vec![]);
    assert!(request.decisions().is_empty());
    assert!(!request.allows(&Decline));

    request.available_decisions = Some(vec![amendment.clone(), Cancel]);
    request.proposed_execpolicy_amendment = None;
    assert_eq!(request.decisions(), [Cancel]);
    assert!(!request.allows(&amendment));
}

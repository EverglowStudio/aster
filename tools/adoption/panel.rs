#[cfg(test)]
fn adoption_initial() -> Panel {
    Panel::new(
        RuntimeSnapshot {
            sequence: 1,
            route: None,
            target: weft_core::relay::RelayTarget {
                app_id: "aster".into(),
                workspace_id: "sample".into(),
                node_id: "local".into(),
            },
            live: None,
            observation_error: None,
            failure: None,
            closed: false,
        },
        true,
    )
}
#[cfg(test)]
fn adoption_noop() -> Intent {
    Intent::NextOutbox
}
#[cfg(test)]
fn adoption_empty(view: &CommandPanelState) -> bool {
    !view.closed
        && !view.refreshing
        && !view.busy
        && view.runtime.sequence == 1
        && view.outbox.entries.is_empty()
        && view.owner.entries.is_empty()
        && view.error.is_none()
}

#[cfg(test)]
fn adoption_initial() -> Browser {
    Browser::default()
}
#[cfg(test)]
fn adoption_noop() -> Intent {
    Intent::NextProjects
}
#[cfg(test)]
fn adoption_empty(view: &WorkspaceState) -> bool {
    !view.closed
        && !view.loading
        && view.lists.projects.is_empty()
        && view.selected.is_none()
        && view.document.is_none()
        && view.error.is_none()
}

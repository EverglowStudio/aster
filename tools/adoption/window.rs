#[cfg(test)]
fn adoption_initial() -> Window {
    Window::default()
}
#[cfg(test)]
fn adoption_noop() -> Intent {
    Intent::NextConversations
}
#[cfg(test)]
fn adoption_empty(view: &WindowState) -> bool {
    view == &WindowState::default()
}

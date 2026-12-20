/// Emits one `tracing` event per controller event under the `limitful` target.
pub fn controller_listener() -> impl Fn(&limitful::ControllerEvent) + Send + Sync + 'static {
    |_: &limitful::ControllerEvent| todo!()
}

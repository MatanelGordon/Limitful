//! A `tracing` subscriber that keeps every event, with the span it landed in.

use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
};

use limitful::ControllerEvent;
use limitful_telemetry::tracing::controller_listener;
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

/// One field of a captured event, with the type it was recorded as.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Str(String),
    U64(u64),
    F64(f64),
    /// Recorded through `Debug` or `Display`.
    Shown(String),
    Other(String),
}

pub fn text(value: &str) -> Value {
    Value::Str(value.to_owned())
}

pub fn shown(value: &str) -> Value {
    Value::Shown(value.to_owned())
}

#[derive(Debug, Clone, PartialEq)]
pub struct Captured {
    pub target: String,
    pub level: Level,
    pub message: String,
    pub fields: BTreeMap<&'static str, Value>,
    /// The span a span-aware subscriber files the event under: its explicit
    /// parent, or for a contextual event the span entered when it was recorded.
    pub span: Option<&'static str>,
}

#[derive(Default)]
struct Reader {
    message: String,
    fields: BTreeMap<&'static str, Value>,
}

impl Visit for Reader {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        } else {
            self.fields
                .insert(field.name(), Value::Shown(format!("{value:?}")));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields.insert(field.name(), text(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(field.name(), Value::U64(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields
            .insert(field.name(), Value::Other(value.to_string()));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name(), Value::Other(value.to_string()));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.fields.insert(field.name(), Value::F64(value));
    }
}

/// A subscriber that keeps every event it is given. It follows the spans of one
/// thread, which is all a `current_thread` test has.
#[derive(Clone, Default)]
pub struct Capture(Arc<Seen>);

#[derive(Default)]
struct Seen {
    events: Mutex<Vec<Captured>>,
    /// The names of the spans made so far; a span's id is its place here, plus one.
    spans: Mutex<Vec<&'static str>>,
    /// The spans entered and not yet exited, innermost last.
    entered: Mutex<Vec<span::Id>>,
}

impl Capture {
    pub fn all(&self) -> Vec<Captured> {
        self.0.events.lock().unwrap().clone()
    }

    fn name(&self, id: &span::Id) -> Option<&'static str> {
        let at = usize::try_from(id.into_u64()).ok()?.checked_sub(1)?;
        self.0.spans.lock().unwrap().get(at).copied()
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, span: &span::Attributes<'_>) -> span::Id {
        let mut spans = self.0.spans.lock().unwrap();
        spans.push(span.metadata().name());
        span::Id::from_u64(spans.len() as u64)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut reader = Reader::default();
        event.record(&mut reader);
        let span = if event.is_root() {
            None
        } else if let Some(parent) = event.parent() {
            self.name(parent)
        } else {
            let entered = self.0.entered.lock().unwrap().last().cloned();
            entered.and_then(|id| self.name(&id))
        };
        self.0.events.lock().unwrap().push(Captured {
            target: event.metadata().target().to_owned(),
            level: *event.metadata().level(),
            message: reader.message,
            fields: reader.fields,
            span,
        });
    }

    fn enter(&self, span: &span::Id) {
        self.0.entered.lock().unwrap().push(span.clone());
    }

    fn exit(&self, span: &span::Id) {
        let mut entered = self.0.entered.lock().unwrap();
        if let Some(at) = entered.iter().rposition(|each| each == span) {
            entered.remove(at);
        }
    }
}

/// The one `tracing` event that `event` becomes.
pub fn traced(event: &ControllerEvent) -> Captured {
    let capture = Capture::default();
    tracing::subscriber::with_default(capture.clone(), || controller_listener()(event));
    let mut all = capture.all();
    assert_eq!(all.len(), 1, "one tracing event per controller event");
    let only = all.remove(0);
    assert_eq!(only.target, "limitful");
    only
}

pub fn fields<const N: usize>(fields: [(&'static str, Value); N]) -> BTreeMap<&'static str, Value> {
    BTreeMap::from(fields)
}

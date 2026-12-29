//! Общий вывод структурированных событий. Правила полей см. в README.
use serde_json::{Map, Value};
use std::{
    fmt,
    io::{self, Write},
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
    span::{Attributes, Id, Record},
};
use tracing_subscriber::{
    Layer,
    filter::filter_fn,
    layer::{Context, SubscriberExt},
    registry::LookupSpan,
};

#[derive(Clone, Copy)]
pub enum Format {
    Console,
    Json,
}

/// Установить один раз до запуска обработчиков. Уровень от error до trace.
pub fn init(
    service: &str,
    level: &str,
    format: Format,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if !identifier(service) {
        return Err("invalid service name".into());
    }
    let level = level
        .parse::<tracing::Level>()
        .map_err(|_| "invalid log level")?;
    let output = Output {
        service: service.to_owned(),
        format,
        writer: io::stdout,
    };
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(event_filter(level))
            .with(output),
    )?;
    Ok(())
}

fn event_filter(level: tracing::Level) -> impl Layer<tracing_subscriber::Registry> {
    // Даже тихий span может содержать идентификаторы для события ERROR.
    filter_fn(move |meta| meta.is_span() || *meta.level() <= level)
}

fn identifier(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

#[derive(Default)]
struct Fields(Map<String, Value>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if matches!(
            field.name(),
            "event" | "operation_id" | "source_id" | "message_id" | "request_id" | "error_code"
        ) && identifier(value)
        {
            self.0.insert(field.name().into(), value.into());
        }
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        if matches!(
            field.name(),
            "duration_ms" | "operation_id" | "source_id" | "message_id" | "request_id"
        ) {
            self.0.insert(field.name().into(), value.into());
        }
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        if let Ok(number) = value.try_into() {
            self.record_u64(field, number);
        }
    }
    // Не вызываем Debug или Display у объектов с неизвестным содержимым.
    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}

struct Output<W> {
    service: String,
    format: Format,
    writer: W,
}

impl<S, W> Layer<S> for Output<W>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'a> tracing_subscriber::fmt::MakeWriter<'a> + Send + Sync + 'static,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id) {
            let mut fields = Fields::default();
            attrs.record(&mut fields);
            span.extensions_mut().insert(fields);
        }
    }

    fn on_record(&self, id: &Id, record: &Record<'_>, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id)
            && let Some(fields) = span.extensions_mut().get_mut::<Fields>()
        {
            record.record(fields);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        if let Some(scope) = ctx.event_scope(event) {
            for span in scope.from_root() {
                if let Some(parent) = span.extensions().get::<Fields>() {
                    fields.0.extend(parent.0.clone());
                }
            }
        }
        event.record(&mut fields);
        let level = event.metadata().level().as_str();
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut line = match self.format {
            Format::Json => {
                fields.0.insert("timestamp_ms".into(), time.into());
                fields
                    .0
                    .insert("service".into(), self.service.clone().into());
                fields.0.insert("level".into(), level.into());
                Value::Object(fields.0).to_string()
            }
            Format::Console => {
                let mut line = format!("{time} {level} {}", self.service);
                for (key, value) in fields.0 {
                    line.push_str(&format!(" {key}={value}"));
                }
                line
            }
        };
        line.push('\n');
        let _ = self.writer.make_writer().write_all(line.as_bytes());
    }
}

#[cfg(test)]
mod tests;

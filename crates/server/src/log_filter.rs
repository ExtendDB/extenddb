// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A filter every subscriber of the binary carries, so that no log output
//! shows a value of the connection string that the commands print as `***`.
//!
//! The PostgreSQL driver logs each query parameter of a connection string
//! that it does not read, with its value, at WARN ("ignoring unrecognized
//! connect parameter"). It reads `password` and no other secret key, so the
//! line shows an `sslpassword` value, a `Password` value, and the part of a
//! query password after a raw `&` (which it reads as the next key). The
//! filter drops every event of the target that logs it, at every level, on
//! every writer (stderr and syslog), whatever the configured log levels.
//!
//! The driver also logs a line of the password file (`.pgpass`) that it
//! cannot parse whole, password included, in the `line` field of its
//! "Malformed line in pgpass file" event. The filter drops that event too,
//! and keeps the other events of the same target, such as the warning that
//! the file's permissions are not strict enough.

use tracing::Metadata;
use tracing_subscriber::filter::FilterFn;

/// The target of the driver's event for a query parameter it does not read.
/// The target holds no other event.
pub const DRIVER_PARAMETER_TARGET: &str = "sqlx_postgres::options::parse";

/// The target of the driver's events about the password file.
pub const DRIVER_PGPASS_TARGET: &str = "sqlx_postgres::options::pgpass";

/// The field that holds the whole line in the driver's event for a
/// malformed line of the password file. No other event of
/// [`DRIVER_PGPASS_TARGET`] has it.
pub const DRIVER_PGPASS_LINE_FIELD: &str = "line";

/// A global filter that drops the events of [`DRIVER_PARAMETER_TARGET`] and
/// the events of [`DRIVER_PGPASS_TARGET`] that have a
/// [`DRIVER_PGPASS_LINE_FIELD`] field. Add it to a subscriber with
/// `SubscriberExt::with`; it decides per callsite, so it costs nothing per
/// event.
pub fn driver_secret_filter() -> FilterFn<fn(&Metadata<'_>) -> bool> {
    FilterFn::new(prints_no_driver_secret)
}

fn prints_no_driver_secret(metadata: &Metadata<'_>) -> bool {
    match metadata.target() {
        DRIVER_PARAMETER_TARGET => false,
        DRIVER_PGPASS_TARGET => metadata.fields().field(DRIVER_PGPASS_LINE_FIELD).is_none(),
        _ => true,
    }
}

/// The target of the warning ExtendDB logs in place of the driver's, which
/// names the unread parameters and shows no value. The target holds no
/// other event.
pub const UNREAD_PARAMETER_TARGET: &str = "extenddb_storage_postgres::unread_parameters";

/// Whether `metadata` is that warning's. A command whose standard output
/// is its answer (`manage` prints JSON) writes the warning to standard
/// error, since the warning is logged when the configuration is loaded.
pub fn is_unread_parameter_warning(metadata: &Metadata<'_>) -> bool {
    metadata.target() == UNREAD_PARAMETER_TARGET
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::fmt::MakeWriter;
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);

    impl Write for Buffer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Buffer {
        type Writer = Self;
        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }

    impl Buffer {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    /// What a subscriber at TRACE prints for the driver's event and an
    /// event of another target, with or without the filter.
    fn printed(filtered: bool) -> String {
        let buffer = Buffer::default();
        let fmt = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(buffer.clone())
            .finish();
        let emit = || {
            for value in ["Zq7SslPassword", "Zq7SecondValue"] {
                tracing::warn!(
                    target: "sqlx_postgres::options::parse",
                    key = "sslpassword",
                    %value,
                    "ignoring unrecognized connect parameter"
                );
            }
            tracing::trace!(
                target: "sqlx_postgres::options::parse",
                value = "Zq7TracePassword",
                "a trace event of the same target"
            );
            tracing::warn!(target: "sqlx_postgres::options::other", "kept by the filter");
            tracing::warn!(target: "extenddb_server", "kept as well");
        };
        if filtered {
            tracing::subscriber::with_default(fmt.with(driver_secret_filter()), emit);
        } else {
            tracing::subscriber::with_default(fmt, emit);
        }
        buffer.text()
    }

    #[test]
    fn the_driver_parameter_event_is_dropped_at_every_level() {
        let out = printed(true);
        assert!(
            !out.contains("Zq7"),
            "a parameter value was printed:\n{out}"
        );
        assert!(!out.contains("ignoring unrecognized"), "{out}");
        assert!(out.contains("kept by the filter"), "{out}");
        assert!(out.contains("kept as well"), "{out}");
    }

    /// The filter is a layer of its own beside the reloadable level filter,
    /// as `serve` sets it: reloading the level to `trace` (as a change of
    /// `log_level` or `sqlx_log_level` does) leaves it in place. The control
    /// stack puts the same rule in the level filter, and the reload drops it.
    #[test]
    fn a_reload_of_the_level_filter_keeps_the_driver_parameter_event_dropped() {
        use tracing_subscriber::{EnvFilter, reload};
        for beside in [true, false] {
            let buffer = Buffer::default();
            let initial = if beside {
                "info,sqlx=warn"
            } else {
                "info,sqlx=warn,sqlx_postgres::options::parse=off"
            };
            let (level, handle) = reload::Layer::new(EnvFilter::new(initial));
            let fmt = tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(buffer.clone());
            let filter = beside.then(driver_secret_filter);
            let subscriber = tracing_subscriber::registry()
                .with(level)
                .with(filter)
                .with(fmt);
            tracing::subscriber::with_default(subscriber, || {
                handle
                    .reload(EnvFilter::new("trace,sqlx=trace"))
                    .expect("reload");
                tracing::warn!(
                    target: "sqlx_postgres::options::parse",
                    value = "Zq7Reloaded",
                    "ignoring unrecognized connect parameter"
                );
            });
            let out = buffer.text();
            assert_eq!(
                out.contains("Zq7Reloaded"),
                !beside,
                "beside={beside}:\n{out}"
            );
        }
    }

    /// What a subscriber at TRACE prints for the driver's password file
    /// events, as the driver emits them, with or without the filter.
    fn printed_pgpass(filtered: bool) -> String {
        let buffer = Buffer::default();
        let fmt = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(buffer.clone())
            .finish();
        let emit = || {
            let line = "h:5432:d:Zq7PgpassPassword".to_owned();
            tracing::warn!(
                target: "sqlx_postgres::options::pgpass",
                line = line,
                "Malformed line in pgpass file: Unexpected end of line"
            );
            tracing::warn!(
                target: "sqlx_postgres::options::pgpass",
                path = "/home/u/.pgpass",
                permissions = "100644",
                "Ignoring path. Permissions are not strict enough",
            );
            tracing::warn!(
                target: "sqlx_postgres::options::pgpass",
                "Superfluous escape in pgpass file"
            );
        };
        if filtered {
            tracing::subscriber::with_default(fmt.with(driver_secret_filter()), emit);
        } else {
            tracing::subscriber::with_default(fmt, emit);
        }
        buffer.text()
    }

    /// The malformed line event is dropped; the other events of the same
    /// target, the permissions warning among them, are kept. The control
    /// is the same subscriber without the filter, which prints the line.
    #[test]
    fn the_malformed_pgpass_line_event_is_dropped_and_the_others_kept() {
        let out = printed_pgpass(true);
        assert!(!out.contains("Zq7"), "a pgpass line was printed:\n{out}");
        assert!(!out.contains("Malformed line"), "{out}");
        assert!(out.contains("Permissions are not strict enough"), "{out}");
        assert!(out.contains("/home/u/.pgpass"), "{out}");
        assert!(out.contains("Superfluous escape in pgpass file"), "{out}");
        let control = printed_pgpass(false);
        assert!(control.contains("h:5432:d:Zq7PgpassPassword"), "{control}");
    }

    /// Control: the same subscriber without the filter prints the values,
    /// so the test above sees the events it drops.
    #[test]
    fn without_the_filter_the_driver_parameter_event_is_printed() {
        let out = printed(false);
        assert!(out.contains("value=Zq7SslPassword"), "{out}");
        assert!(out.contains("a trace event of the same target"), "{out}");
    }
}

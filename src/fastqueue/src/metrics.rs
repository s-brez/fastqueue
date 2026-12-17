//! FastQueue metrics snapshot types.

use std::fmt::Write as _;

/// Snapshot of one consumer's metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerMetricsSnapshot {
    /// Consumer label.
    pub consumer: String,
    /// `read_counter - c_local` clamped non-negative.
    pub fastqueue_consumer_lag_bytes: u64,
    /// `write_counter - c_local` clamped non-negative.
    pub fastqueue_consumer_overwrite_lag_bytes: u64,
    /// Overflow count (pre-copy + post-copy overflow).
    pub fastqueue_overflow_total: u64,
    /// Invalid-size count.
    pub fastqueue_invalid_size_total: u64,
}

impl ConsumerMetricsSnapshot {
    /// Renders the snapshot in Prometheus exposition format.
    pub fn to_prometheus(&self) -> String {
        let mut out = String::new();
        let consumer = prometheus_label_value(&self.consumer);
        for (name, help, metric_type, value) in [
            (
                "fastqueue_consumer_lag_bytes",
                "Committed lag in bytes (read_counter - consumer cursor).",
                "gauge",
                self.fastqueue_consumer_lag_bytes,
            ),
            (
                "fastqueue_consumer_overwrite_lag_bytes",
                "Overwrite-risk lag in bytes (write_counter - consumer cursor).",
                "gauge",
                self.fastqueue_consumer_overwrite_lag_bytes,
            ),
            (
                "fastqueue_overflow_total",
                "Overflow detections.",
                "counter",
                self.fastqueue_overflow_total,
            ),
            (
                "fastqueue_invalid_size_total",
                "Invalid payload_len detections.",
                "counter",
                self.fastqueue_invalid_size_total,
            ),
        ] {
            push_consumer_metric(&mut out, name, help, metric_type, &consumer, value);
        }

        out
    }
}

fn push_consumer_metric(
    out: &mut String,
    name: &str,
    help: &str,
    metric_type: &str,
    consumer: &str,
    value: u64,
) {
    out.push_str("# HELP ");
    out.push_str(name);
    out.push(' ');
    out.push_str(help);
    out.push('\n');
    out.push_str("# TYPE ");
    out.push_str(name);
    out.push(' ');
    out.push_str(metric_type);
    out.push('\n');
    writeln!(&mut *out, "{name}{{consumer=\"{consumer}\"}} {value}")
        .expect("writing to String cannot fail");
}

fn prometheus_label_value(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str(r"\\"),
            '"' => escaped.push_str(r#"\""#),
            '\n' => escaped.push_str(r"\n"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

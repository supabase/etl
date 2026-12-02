use std::sync::{Arc, Mutex};

use metrics::{
    Counter, CounterFn, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder,
    SharedString, Unit, with_local_recorder,
};

use super::*;

/// One captured counter increment.
#[derive(Debug, PartialEq, Eq)]
struct CounterIncrement {
    /// Metric name.
    metric: String,
    /// Event-type label value.
    event_type: String,
    /// Incremented value.
    value: u64,
}

/// Counter handle that records increments for assertions.
struct CapturingCounter {
    /// Metric name.
    metric: String,
    /// Event-type label value.
    event_type: String,
    /// Shared captured increments.
    increments: Arc<Mutex<Vec<CounterIncrement>>>,
}

impl CounterFn for CapturingCounter {
    fn increment(&self, value: u64) {
        self.increments.lock().unwrap().push(CounterIncrement {
            metric: self.metric.clone(),
            event_type: self.event_type.clone(),
            value,
        });
    }

    fn absolute(&self, value: u64) {
        self.increment(value);
    }
}

/// One captured histogram observation.
#[derive(Debug, PartialEq)]
struct HistogramObservation {
    /// Metric name.
    metric: String,
    /// Event-type label value.
    event_type: String,
    /// Recorded value.
    value: f64,
}

/// Histogram handle that records observations for assertions.
struct CapturingHistogram {
    /// Metric name.
    metric: String,
    /// Event-type label value.
    event_type: String,
    /// Shared captured observations.
    observations: Arc<Mutex<Vec<HistogramObservation>>>,
}

impl HistogramFn for CapturingHistogram {
    fn record(&self, value: f64) {
        self.observations.lock().unwrap().push(HistogramObservation {
            metric: self.metric.clone(),
            event_type: self.event_type.clone(),
            value,
        });
    }
}

/// Recorder that captures counters and histograms.
#[derive(Default)]
struct CapturingRecorder {
    /// Shared captured counter increments.
    increments: Arc<Mutex<Vec<CounterIncrement>>>,
    /// Shared captured histogram observations.
    observations: Arc<Mutex<Vec<HistogramObservation>>>,
}

impl Recorder for CapturingRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        let event_type = key
            .labels()
            .find(|label| label.key() == EVENT_TYPE_LABEL)
            .map(|label| label.value().to_owned())
            .unwrap_or_default();
        Counter::from_arc(Arc::new(CapturingCounter {
            metric: key.name().to_owned(),
            event_type,
            increments: Arc::clone(&self.increments),
        }))
    }

    fn register_gauge(&self, _key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        let event_type = key
            .labels()
            .find(|label| label.key() == EVENT_TYPE_LABEL)
            .map(|label| label.value().to_owned())
            .unwrap_or_default();
        Histogram::from_arc(Arc::new(CapturingHistogram {
            metric: key.name().to_owned(),
            event_type,
            observations: Arc::clone(&self.observations),
        }))
    }
}

#[test]
fn streaming_metadata_merge_preserves_operation_presence_and_breakdown() {
    let mut streaming_payload_metadata = StreamingPayloadMetadata::default();
    streaming_payload_metadata.merge(StreamingPayloadMetadata::default());
    assert!(streaming_payload_metadata.by_event_type().next().is_none());

    streaming_payload_metadata.merge(StreamingPayloadMetadata::insert(0));
    assert_eq!(streaming_payload_metadata.by_event_type().collect::<Vec<_>>(), [("insert", 0)]);

    streaming_payload_metadata.merge(StreamingPayloadMetadata::default());
    streaming_payload_metadata.merge(StreamingPayloadMetadata::update(5));
    streaming_payload_metadata.merge(StreamingPayloadMetadata::delete(u64::MAX));
    streaming_payload_metadata.merge(StreamingPayloadMetadata::insert(11));
    streaming_payload_metadata.merge(StreamingPayloadMetadata::delete(1));

    assert_eq!(streaming_payload_metadata.total_bytes(), u64::MAX);
    assert_eq!(
        streaming_payload_metadata.by_event_type().collect::<Vec<_>>(),
        [("insert", 11), ("update", 5), ("delete", u64::MAX)]
    );
}

#[test]
fn table_copy_batch_aggregates_counters_and_preserves_row_sizes() {
    let recorder = CapturingRecorder::default();

    with_local_recorder(&recorder, || {
        let first_metadata = TableCopyPayloadMetadata::new(3);
        let second_metadata = TableCopyPayloadMetadata::new(5);
        let mut ingestion_metrics = TableCopyIngestionMetrics::new();
        ingestion_metrics.record_row_size(first_metadata);
        ingestion_metrics.record_row_size(second_metadata);

        let mut table_copy_batch_metadata = TableCopyPayloadMetadata::default();
        table_copy_batch_metadata.merge(first_metadata);
        table_copy_batch_metadata.merge(second_metadata);
        table_copy_batch_metadata.record_received();
        table_copy_batch_metadata.record_processed("test_destination", true);
    });

    assert_eq!(
        *recorder.increments.lock().unwrap(),
        [
            CounterIncrement {
                metric: ETL_BYTES_RECEIVED_TOTAL.to_owned(),
                event_type: "copy".to_owned(),
                value: 8,
            },
            CounterIncrement {
                metric: ETL_BYTES_PROCESSED_TOTAL.to_owned(),
                event_type: "copy".to_owned(),
                value: 8,
            },
        ]
    );
    assert_eq!(
        *recorder.observations.lock().unwrap(),
        [
            HistogramObservation {
                metric: ETL_ROW_SIZE_BYTES.to_owned(),
                event_type: "copy".to_owned(),
                value: 3.0,
            },
            HistogramObservation {
                metric: ETL_ROW_SIZE_BYTES.to_owned(),
                event_type: "copy".to_owned(),
                value: 5.0,
            },
        ]
    );
}

#[test]
fn received_and_processed_metadata_render_to_distinct_metrics() {
    let recorder = CapturingRecorder::default();

    with_local_recorder(&recorder, || {
        let mut ingestion_metrics = StreamingIngestionMetrics::new();
        let insert_metadata = StreamingPayloadMetadata::insert(3);
        ingestion_metrics.record_received(insert_metadata);
        let update_metadata = StreamingPayloadMetadata::update(5);
        ingestion_metrics.record_received(update_metadata);

        let mut streaming_payload_metadata = insert_metadata;
        streaming_payload_metadata.merge(update_metadata);
        streaming_payload_metadata.record_processed("test_destination", true);
    });

    assert_eq!(
        *recorder.increments.lock().unwrap(),
        [
            CounterIncrement {
                metric: ETL_BYTES_RECEIVED_TOTAL.to_owned(),
                event_type: "insert".to_owned(),
                value: 3,
            },
            CounterIncrement {
                metric: ETL_BYTES_RECEIVED_TOTAL.to_owned(),
                event_type: "update".to_owned(),
                value: 5,
            },
            CounterIncrement {
                metric: ETL_BYTES_PROCESSED_TOTAL.to_owned(),
                event_type: "insert".to_owned(),
                value: 3,
            },
            CounterIncrement {
                metric: ETL_BYTES_PROCESSED_TOTAL.to_owned(),
                event_type: "update".to_owned(),
                value: 5,
            },
        ]
    );
}

#[test]
fn zero_byte_streaming_metadata_records_histogram_observation() {
    let recorder = CapturingRecorder::default();

    with_local_recorder(&recorder, || {
        let mut ingestion_metrics = StreamingIngestionMetrics::new();
        ingestion_metrics.record_row_size(StreamingPayloadMetadata::insert(0));
        ingestion_metrics.record_row_size(StreamingPayloadMetadata::default());
    });

    assert_eq!(
        *recorder.observations.lock().unwrap(),
        [HistogramObservation {
            metric: ETL_ROW_SIZE_BYTES.to_owned(),
            event_type: "insert".to_owned(),
            value: 0.0,
        }]
    );
}

/// Tracing subscriber that counts egress metric events.
#[cfg(feature = "egress")]
#[derive(Clone, Default)]
struct EgressEventCounter {
    /// Shared number of observed egress metric events.
    count: Arc<Mutex<usize>>,
}

#[cfg(feature = "egress")]
impl tracing::Subscriber for EgressEventCounter {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().fields().field("egress_metric").is_some() {
            *self.count.lock().unwrap() += 1;
        }
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[cfg(feature = "egress")]
#[test]
fn processed_metadata_logs_egress_metrics_only_when_enabled() {
    for emit_egress_metrics in [true, false] {
        let recorder = CapturingRecorder::default();
        let subscriber = EgressEventCounter::default();

        tracing::subscriber::with_default(subscriber.clone(), || {
            with_local_recorder(&recorder, || {
                TableCopyPayloadMetadata::new(3)
                    .record_processed("test_destination", emit_egress_metrics);
                StreamingPayloadMetadata::insert(5)
                    .record_processed("test_destination", emit_egress_metrics);
            });
        });

        let expected_egress_events = if emit_egress_metrics { 2 } else { 0 };
        assert_eq!(*subscriber.count.lock().unwrap(), expected_egress_events);
        assert_eq!(
            *recorder.increments.lock().unwrap(),
            [
                CounterIncrement {
                    metric: ETL_BYTES_PROCESSED_TOTAL.to_owned(),
                    event_type: "copy".to_owned(),
                    value: 3,
                },
                CounterIncrement {
                    metric: ETL_BYTES_PROCESSED_TOTAL.to_owned(),
                    event_type: "insert".to_owned(),
                    value: 5,
                },
            ]
        );
    }
}

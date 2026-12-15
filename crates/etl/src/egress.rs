//! Usage logging for acknowledged batches.

/// Reports source payload bytes once the destination acknowledges a batch.
/// This excludes destination encoding and network overhead.
pub(crate) fn log_processed_bytes(
    destination_type: &'static str,
    processing_type: &'static str,
    bytes_sent: u64,
) {
    tracing::info!(
        message = "etl_processed_bytes",
        egress_metric = true,
        destination_type,
        processing_type,
        bytes_sent
    );
}

package com.poc.sanction.review.messaging;

/** Where a record came from, for logs, tracking rows and the DLQ. */
public record RecordMeta(String topic, int partition, long offset) {
}

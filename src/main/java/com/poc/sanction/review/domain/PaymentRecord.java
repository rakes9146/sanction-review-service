package com.poc.sanction.review.domain;

import java.time.Instant;
import java.util.Map;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

/** The latest known status of one payment (collection {@code payment_records}), built from payment.status.v1. The id is the payment id. */
@Document("payment_records")
@CompoundIndex(name = "by_category", def = "{'category': 1, 'updated_at': -1}")
public record PaymentRecord(
        @Id String paymentId,
        @Field("txn_ref") String txnRef,
        @Field("format") String format,
        @Field("amount") Map<String, Object> amount,
        @Field("parties") Map<String, Object> parties,
        @Field("state") String state,
        @Field("category") String category,
        @Field("ai_level") String aiLevel,
        @Field("reason_code") String reasonCode,
        @Field("payment_version") long paymentVersion,
        @Field("updated_at") Instant updatedAt) {
}

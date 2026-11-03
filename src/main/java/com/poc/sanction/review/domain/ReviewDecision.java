package com.poc.sanction.review.domain;

import java.time.Instant;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

/** One decision of an officer. Unique per {case_id, idempotency_key}: the same key can never create a second decision. */
@Document("review_decisions")
@CompoundIndex(name = "case_key_uq", def = "{'case_id': 1, 'idempotency_key': 1}", unique = true)
public record ReviewDecision(
        @Id String decisionId,
        @Field("case_id") String caseId,
        @Field("payment_id") String paymentId,
        @Field("request_id") String requestId,
        @Field("decision") String decision,
        @Field("reason") String reason,
        @Field("rfi_text") String rfiText,
        @Field("reviewer_user_id") String reviewerUserId,
        @Field("reviewer_role") String reviewerRole,
        @Field("idempotency_key") String idempotencyKey,
        @Field("request_hash") String requestHash,
        @Field("expected_payment_version") long expectedPaymentVersion,
        @Field("command_event_id") String commandEventId,
        @Field("status") DecisionStatus status,
        @Field("not_applied_reason") String notAppliedReason,
        @Field("payment_state") String paymentState,
        @Field("payment_version_after") Long paymentVersionAfter,
        @Field("partition") Integer partition,
        @Field("offset") Long offset,
        @Field("created_at") Instant createdAt,
        @Field("published_at") Instant publishedAt,
        @Field("updated_at") Instant updatedAt) {
}

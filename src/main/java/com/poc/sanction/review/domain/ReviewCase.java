package com.poc.sanction.review.domain;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.index.CompoundIndexes;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

/**
 * One review case; the Mongo id is the case id. {@code version} is the row version used for safe updates; {@code paymentVersion} is the
 * last known payment version, which the UI sends back as If-Match and which the orchestrator checks again.
 * A QA case is a payment the AI already released: {@code aiLevel} is the AI level that cleared it (L1 or L2) and {@code qaOutcome} stays
 * null (pending) until an officer validates it (CONFIRMED or ESCALATED, with {@code validatedBy} / {@code validatedAt}).
 */
@Document("review_cases")
@CompoundIndexes({
        @CompoundIndex(name = "queue", def = "{'status': 1, 'priority_rank': 1, 'due_at': 1}"),
        @CompoundIndex(name = "by_payment", def = "{'payment_id': 1}")
})
public record ReviewCase(
        @Id String caseId,
        @Field("request_id") String requestId,
        @Field("payment_id") String paymentId,
        @Field("txn_ref") String txnRef,
        @Field("format") String format,
        @Field("amount") Map<String, Object> amount,
        @Field("parties") Map<String, Object> parties,
        @Field("tier") String tier,
        @Field("priority") String priority,
        @Field("priority_rank") int priorityRank,
        @Field("reasons") List<Map<String, Object>> reasons,
        @Field("floors") List<String> floors,
        @Field("alert_score") Double alertScore,
        @Field("screening_outcome") String screeningOutcome,
        @Field("case_pack") Map<String, Object> casePack,
        @Field("hits") List<Map<String, Object>> hits,
        @Field("ai_summary_ref") String aiSummaryRef,
        @Field("status") CaseStatus status,
        @Field("claimed_by") String claimedBy,
        @Field("claimed_at") Instant claimedAt,
        @Field("payment_version") long paymentVersion,
        @Field("due_at") Instant dueAt,
        @Field("rfi_reply") boolean rfiReply,
        @Field("version") long version,
        @Field("timeline") List<Map<String, Object>> timeline,
        @Field("source_event_id") String sourceEventId,
        @Field("traceparent") String traceparent,
        @Field("created_at") Instant createdAt,
        @Field("updated_at") Instant updatedAt,
        @Field("ai_level") String aiLevel,
        @Field("qa_outcome") String qaOutcome,
        @Field("validated_by") String validatedBy,
        @Field("validated_at") Instant validatedAt) {
}

package com.poc.sanction.review.web.dto;

import java.util.Map;

/** Payload of review.decision.command.v1 (sample 10). {@code reviewer} holds user_id and role. */
public record DecisionCommandPayload(String decisionId, String caseId, String decision, String reason, String rfiText,
                                     Map<String, String> reviewer, long expectedPaymentVersion, String idempotencyKey,
                                     String submittedAt) {
}

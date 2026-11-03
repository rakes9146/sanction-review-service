package com.poc.sanction.review.web.dto;

import com.poc.sanction.review.domain.ReviewDecision;
import java.time.Instant;

/** Progress of one decision: PENDING_PUBLICATION -> PENDING_PROCESSING -> APPLIED | NOT_APPLIED (with reason) | NO_RESPONSE. */
public record DecisionView(String decisionId, String caseId, String decision, String status, String notAppliedReason, String paymentState,
                           Long paymentVersionAfter, String reviewerUserId, Instant createdAt, Instant publishedAt, Instant updatedAt) {

    public static DecisionView of(ReviewDecision d) {
        return new DecisionView(d.decisionId(), d.caseId(), d.decision(), d.status().name(), d.notAppliedReason(), d.paymentState(),
                d.paymentVersionAfter(), d.reviewerUserId(), d.createdAt(), d.publishedAt(), d.updatedAt());
    }
}

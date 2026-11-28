package com.poc.sanction.review.web.dto;

import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.domain.ReviewCase;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** One row of the queue. */
public record CaseSummary(String caseId, String paymentId, String requestId, String txnRef, String format, Map<String, Object> amount,
                          Map<String, Object> parties, String tier, String priority, boolean overdue, String status, String claimedBy,
                          List<String> floors, Double alertScore, Instant dueAt, boolean rfiReply, long paymentVersion, Instant createdAt,
                          String aiLevel, String qaOutcome) {

    public static CaseSummary of(ReviewCase c, Instant now) {
        return new CaseSummary(c.caseId(), c.paymentId(), c.requestId(), c.txnRef(), c.format(), c.amount(), c.parties(), c.tier(), c.priority(),
                overdue(c, now), c.status().name(), c.claimedBy(), c.floors(), c.alertScore(), c.dueAt(), c.rfiReply(), c.paymentVersion(),
                c.createdAt(), c.aiLevel(), c.qaOutcome());
    }

    static boolean overdue(ReviewCase c, Instant now) {
        return c.status() != CaseStatus.CLOSED && c.dueAt() != null && c.dueAt().isBefore(now);
    }
}

package com.poc.sanction.review.web.dto;

import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.domain.ReviewCase;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The full case pack for the officer: payment summary, hits, floors, the AI summary, the cited clauses WITH their text (so the UI never
 * asks another service), draft RFI / notice, and the timeline. Values are masked upstream; the response header ETag is the payment version.
 */
public record CaseDetail(String caseId, String paymentId, String requestId, String txnRef, String format, Map<String, Object> amount,
                         Map<String, Object> parties, String tier, String priority, boolean overdue, String status, String claimedBy,
                         Instant claimedAt, List<String> floors, Double alertScore, String screeningOutcome,
                         List<Map<String, Object>> reasons, Map<String, Object> casePack, List<Map<String, Object>> hits,
                         String aiSummaryRef, Instant dueAt, boolean rfiReply, long paymentVersion, List<Map<String, Object>> timeline,
                         Instant createdAt, Instant updatedAt, String aiLevel, String qaOutcome, String validatedBy,
                         Instant validatedAt) {

    public static CaseDetail of(ReviewCase c, Instant now) {
        boolean overdue = c.status() != CaseStatus.CLOSED && c.dueAt() != null && c.dueAt().isBefore(now);
        return new CaseDetail(c.caseId(), c.paymentId(), c.requestId(), c.txnRef(), c.format(), c.amount(), c.parties(), c.tier(), c.priority(),
                overdue, c.status().name(), c.claimedBy(), c.claimedAt(), c.floors(), c.alertScore(), c.screeningOutcome(), c.reasons(),
                c.casePack(), c.hits(), c.aiSummaryRef(), c.dueAt(), c.rfiReply(), c.paymentVersion(), c.timeline(), c.createdAt(),
                c.updatedAt(), c.aiLevel(), c.qaOutcome(), c.validatedBy(), c.validatedAt());
    }
}

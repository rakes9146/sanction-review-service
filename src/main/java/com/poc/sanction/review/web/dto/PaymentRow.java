package com.poc.sanction.review.web.dto;

import com.poc.sanction.review.domain.ListReference;
import com.poc.sanction.review.domain.PaymentRecord;
import com.poc.sanction.review.domain.ReviewCase;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/** One row of the payment list. {@code caseId} is null when no person ever had to look (released by screening). */
public record PaymentRow(String paymentId, String txnRef, String format, Map<String, Object> amount, Map<String, Object> parties,
                         String state, String category, String aiLevel, String reasonCode, Instant updatedAt, String caseId,
                         String qaOutcome, List<String> listReferences) {

    public static PaymentRow of(PaymentRecord p, ReviewCase c) {
        return new PaymentRow(p.paymentId(), p.txnRef(), p.format(),
                p.amount() == null || p.amount().isEmpty() ? (c == null ? null : c.amount()) : p.amount(),
                p.parties() == null || p.parties().isEmpty() ? (c == null ? null : c.parties()) : p.parties(),
                p.state(), p.category(), p.aiLevel(), p.reasonCode(), p.updatedAt(), c == null ? null : c.caseId(),
                c == null ? null : c.qaOutcome(), c == null ? List.of() : ListReference.of(c.hits()));
    }
}

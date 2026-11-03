package com.poc.sanction.review.service;

import com.poc.sanction.review.domain.CaseStatus;
import java.util.Set;

/**
 * What happens to a CASE when the orchestrator answers a decision (service skill section 4). Pure, so it is easy to test.
 *
 * APPLIED     payment is final (RELEASED / REJECTED / BLOCKED ...) -> CLOSED
 * APPLIED     payment is RFI_PENDING                               -> RFI_WAITING (the officer waits for the customer)
 * APPLIED     payment is back in REVIEW_PENDING_L3                 -> OPEN (re-queued)
 * NOT_APPLIED                                                      -> CLAIMED again by the same officer so they can retry, or OPEN if nobody holds it
 */
public final class CaseStateMachine {

    private static final Set<String> FINAL_PAYMENT_STATES = Set.of("RELEASED", "REJECTED", "BLOCKED", "VALIDATION_FAILED");

    private CaseStateMachine() {
    }

    public static CaseStatus afterAnswer(boolean applied, String paymentState, String claimedBy) {
        if (!applied) {
            return claimedBy != null ? CaseStatus.CLAIMED : CaseStatus.OPEN;
        }
        if (paymentState != null && FINAL_PAYMENT_STATES.contains(paymentState)) {
            return CaseStatus.CLOSED;
        }
        if ("RFI_PENDING".equals(paymentState)) {
            return CaseStatus.RFI_WAITING;
        }
        return CaseStatus.OPEN;
    }
}

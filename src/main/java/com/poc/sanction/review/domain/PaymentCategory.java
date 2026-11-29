package com.poc.sanction.review.domain;

import java.util.Set;

/**
 * Where a payment stands, in the words of the screen. This one function is the whole rule:
 * released by an officer, else released by the AI, else released by screening; or waiting for the L3 officer.
 */
public enum PaymentCategory {
    AUTO_RELEASED, AI_RELEASED, PENDING_L3, L3_RELEASED, REJECTED_OR_BLOCKED, IN_PROGRESS;

    private static final Set<String> WAITING_FOR_L3 = Set.of("REVIEW_PENDING_L3", "RFI_PENDING", "SCREENING_INCOMPLETE");

    /**
     * @param state      the payment state from payment.status
     * @param aiLevel    L1 or L2 when the AI looked at the payment, else null
     * @param reviewTier OFFICER once the payment went to the L3 officer
     */
    public static PaymentCategory of(String state, String aiLevel, String reviewTier) {
        if ("RELEASED".equals(state)) {
            if ("OFFICER".equals(reviewTier)) {
                return L3_RELEASED;
            }
            return aiLevel == null ? AUTO_RELEASED : AI_RELEASED;
        }
        if (WAITING_FOR_L3.contains(state)) {
            return PENDING_L3;
        }
        return "REJECTED".equals(state) || "BLOCKED".equals(state) ? REJECTED_OR_BLOCKED : IN_PROGRESS;
    }
}

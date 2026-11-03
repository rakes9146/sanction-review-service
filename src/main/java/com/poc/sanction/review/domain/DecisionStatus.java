package com.poc.sanction.review.domain;

import java.util.Set;

/**
 * What the officer sees: Pending publication -> Pending processing -> Applied | Not applied (with reason).
 * NO_RESPONSE means the orchestrator did not answer in time; a late answer still moves it on.
 */
public enum DecisionStatus {
    PENDING_PUBLICATION, PENDING_PROCESSING, APPLIED, NOT_APPLIED, NO_RESPONSE;

    /** Statuses that review.status.v1 may still change. */
    public static final Set<DecisionStatus> OPEN_FOR_ANSWER = Set.of(PENDING_PUBLICATION, PENDING_PROCESSING, NO_RESPONSE);

    public boolean isFinal() {
        return this == APPLIED || this == NOT_APPLIED;
    }
}

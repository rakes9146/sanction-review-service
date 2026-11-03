package com.poc.sanction.review.domain;

/** Lifecycle of a review case (service skill section 4). */
public enum CaseStatus {
    /** waiting in the queue */
    OPEN,
    /** an officer has claimed it */
    CLAIMED,
    /** a decision was submitted and the orchestrator has not answered yet */
    DECISION_PENDING,
    /** the officer asked for information; the payment waits in RFI_PENDING */
    RFI_WAITING,
    CLOSED
}

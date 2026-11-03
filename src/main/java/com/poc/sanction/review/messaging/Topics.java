package com.poc.sanction.review.messaging;

/** Topic names and consumer groups from shared-contracts section 5. */
public final class Topics {

    public static final String REVIEW_REQUESTED = "review.requested.v1";
    public static final String REVIEW_DECISION = "review.decision.command.v1";
    public static final String REVIEW_STATUS = "review.status.v1";
    public static final String PAYMENT_STATUS = "payment.status.v1";
    public static final String AUDIT_EVENTS = "audit.events.v1";
    public static final String DLQ = "review.dlq.v1";

    public static final String GROUP_REQUESTED = "review-svc";
    public static final String GROUP_STATUS = "review-status";
    public static final String GROUP_PAYMENT_STATUS = "review-payment-status";

    public static final String SERVICE = "sanction-review";
    public static final String PRODUCER = SERVICE + "@1.0.0";

    private Topics() {
    }
}

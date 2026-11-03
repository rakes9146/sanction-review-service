package com.poc.sanction.review.web.dto;

/** Body of POST /cases/{id}/decisions. decision: RELEASE, REJECT, BLOCK, REQUEST_INFO (L3 cases) or QA_CONFIRM, QA_ESCALATE (QA cases). */
public record DecisionRequest(String decision, String reason, String rfiText) {
}

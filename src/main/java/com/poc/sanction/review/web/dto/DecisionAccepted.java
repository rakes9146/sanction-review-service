package com.poc.sanction.review.web.dto;

/** The 202 answer (sample 14). The decision only COUNTS once the orchestrator confirms it: poll the decision or listen on the stream. */
public record DecisionAccepted(String decisionId, String caseId, String status) {
}

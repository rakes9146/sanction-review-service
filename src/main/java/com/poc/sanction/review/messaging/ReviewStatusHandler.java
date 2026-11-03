package com.poc.sanction.review.messaging;

import com.poc.sanction.review.service.CaseService;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/** Consumer of review.status.v1: the orchestrator says APPLIED or NOT_APPLIED for a decision. */
@Component
public class ReviewStatusHandler implements EventHandler {

    private final IdempotentRunner idempotent;
    private final CaseService cases;

    public ReviewStatusHandler(IdempotentRunner idempotent, CaseService cases) {
        this.idempotent = idempotent;
        this.cases = cases;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"ReviewDecisionProcessed".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        return idempotent.once(Topics.GROUP_STATUS, env.eventId(), () -> cases.onReviewStatus(env));
    }
}

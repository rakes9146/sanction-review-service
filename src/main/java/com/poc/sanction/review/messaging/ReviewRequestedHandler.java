package com.poc.sanction.review.messaging;

import com.poc.sanction.review.service.CaseService;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/** Consumer of review.requested.v1: a new case, or a re-open after an RFI reply. A duplicate event is a no-op (processed_events + unique case id). */
@Component
public class ReviewRequestedHandler implements EventHandler {

    private final IdempotentRunner idempotent;
    private final CaseService cases;

    public ReviewRequestedHandler(IdempotentRunner idempotent, CaseService cases) {
        this.idempotent = idempotent;
        this.cases = cases;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"ReviewRequested".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        env.requiredRequestId();
        return idempotent.once(Topics.GROUP_REQUESTED, env.eventId(), () -> cases.onReviewRequested(env));
    }
}

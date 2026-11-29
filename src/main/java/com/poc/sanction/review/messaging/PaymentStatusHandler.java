package com.poc.sanction.review.messaging;

import com.poc.sanction.review.service.CaseService;
import com.poc.sanction.review.service.PaymentService;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;

/** Consumer of payment.status.v1 (every payment): keeps the payment version of open cases current and re-opens a case whose RFI window ended. */
@Component
public class PaymentStatusHandler implements EventHandler {

    private final IdempotentRunner idempotent;
    private final CaseService cases;

    private final PaymentService payments;

    public PaymentStatusHandler(IdempotentRunner idempotent, CaseService cases, PaymentService payments) {
        this.idempotent = idempotent;
        this.cases = cases;
        this.payments = payments;
    }

    @Override
    public Mono<Void> handle(JsonNode root, RecordMeta meta) {
        Env env = new Env(root);
        if (!"PaymentStatusChanged".equals(env.eventType())) {
            throw new PoisonEventException("unknown event type: " + env.eventType());
        }
        return idempotent.once(Topics.GROUP_PAYMENT_STATUS, env.eventId(), () -> payments.record(env).then(cases.onPaymentStatus(env)));
    }
}

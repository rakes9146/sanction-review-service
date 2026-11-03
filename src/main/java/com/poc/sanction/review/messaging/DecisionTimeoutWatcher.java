package com.poc.sanction.review.messaging;

import com.poc.sanction.review.audit.AuditPublisher;
import com.poc.sanction.review.audit.AuditPublisher.Ctx;
import com.poc.sanction.review.config.ReviewProperties;
import com.poc.sanction.review.repository.ReviewCaseRepository;
import com.poc.sanction.review.repository.ReviewDecisionRepository;
import com.poc.sanction.review.service.StreamBus;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * A decision that was published but got no review.status.v1 within {@code review.status-timeout-seconds} (default 60) is shown as NO_RESPONSE.
 * The case stays DECISION_PENDING, locked to the same officer; a late answer from the orchestrator still moves everything on.
 * Counted in the metric review.decisions.no_response and audited as DECISION_NO_RESPONSE.
 */
@Component
public class DecisionTimeoutWatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(DecisionTimeoutWatcher.class);

    private final ReviewDecisionRepository decisions;
    private final ReviewCaseRepository cases;
    private final AuditPublisher audit;
    private final StreamBus stream;
    private final ReviewProperties props;
    private final Clock clock;
    private final Counter noResponse;
    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public DecisionTimeoutWatcher(ReviewDecisionRepository decisions, ReviewCaseRepository cases, AuditPublisher audit, StreamBus stream,
                                  ReviewProperties props, Clock clock, MeterRegistry metrics) {
        this.decisions = decisions;
        this.cases = cases;
        this.audit = audit;
        this.stream = stream;
        this.props = props;
        this.clock = clock;
        this.noResponse = metrics.counter("review.decisions.no_response");
    }

    @Override
    public void start() {
        subscription = Flux.interval(Duration.ofSeconds(1))
                .onBackpressureDrop()
                .concatMap(tick -> sweep().onErrorResume(e -> {
                    log.error("timeout sweep failed: {}", e.toString());
                    return Mono.empty();
                }))
                .subscribe();
        running.set(true);
    }

    /** One pass. Public so a test can run it without waiting. */
    public Mono<Void> sweep() {
        return decisions.findWaitingSince(clock.instant().minusSeconds(props.statusTimeoutSeconds()))
                .concatMap(d -> decisions.markNoResponse(d.decisionId()).flatMap(updated -> cases.findById(updated.caseId())
                        .flatMap(c -> audit.record(new Ctx(c.requestId(), c.paymentId(), null, c.traceparent()), "DECISION_NO_RESPONSE", "REVIEW",
                                "FAILURE", "USER", updated.reviewerUserId(), "no review.status within " + props.statusTimeoutSeconds() + " s",
                                Map.of("decision_id", updated.decisionId(), "case_id", c.caseId()))
                                .doOnSuccess(v -> {
                                    noResponse.increment();
                                    log.warn("decision has no answer requestId={} decisionId={}", c.requestId(), updated.decisionId());
                                    stream.publish("decision.progress", Map.of("decision_id", updated.decisionId(), "case_id", c.caseId(),
                                            "status", updated.status().name()));
                                }))))
                .then();
    }

    @Override
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}

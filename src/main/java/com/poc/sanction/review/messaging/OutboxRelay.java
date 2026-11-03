package com.poc.sanction.review.messaging;

import com.poc.sanction.review.audit.AuditPublisher;
import com.poc.sanction.review.audit.AuditPublisher.Ctx;
import com.poc.sanction.review.config.ReviewProperties;
import com.poc.sanction.review.outbox.OutboundEvent;
import com.poc.sanction.review.outbox.OutboxRepository;
import com.poc.sanction.review.repository.ReviewDecisionRepository;
import com.poc.sanction.review.service.StreamBus;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderOptions;
import reactor.kafka.sender.SenderRecord;
import reactor.kafka.sender.SenderResult;
import reactor.util.retry.Retry;

/**
 * Publishes PENDING outbox rows (the decision commands), oldest first: {@code retry.attempts} attempts, fixed backoff, the SAME event_id and
 * stored JSON every time, header x-attempt = the attempt number. On success the decision moves PENDING_PUBLICATION -> PENDING_PROCESSING
 * (with partition and offset) and DECISION_PUBLISHED is audited. If every attempt fails the row stays PENDING and is tried again after a pause:
 * a decision is never dropped, and the officer keeps seeing "pending publication".
 */
@Component
public class OutboxRelay implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private static final int BATCH = 50;
    private static final long PAUSE_AFTER_FAILED_ROUND_MS = 5_000;

    private final OutboxRepository outbox;
    private final ReviewDecisionRepository decisions;
    private final AuditPublisher audit;
    private final StreamBus stream;
    private final ReviewProperties props;
    private final KafkaSender<String, String> sender;
    private final AtomicBoolean running = new AtomicBoolean();
    private Disposable subscription;

    public OutboxRelay(OutboxRepository outbox, ReviewDecisionRepository decisions, AuditPublisher audit, StreamBus stream,
                       ReviewProperties props) {
        this.outbox = outbox;
        this.decisions = decisions;
        this.audit = audit;
        this.stream = stream;
        this.props = props;
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.kafka().bootstrapServers());
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        cfg.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        cfg.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        cfg.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.sender = KafkaSender.create(SenderOptions.<String, String>create(cfg));
    }

    @Override
    public void start() {
        // The one place that subscribes to the poll loop; a tick is dropped if the previous batch is still running.
        subscription = Flux.interval(Duration.ofMillis(props.outboxPollMs()))
                .onBackpressureDrop()
                .concatMap(tick -> publishBatch().onErrorResume(e -> {
                    log.error("outbox batch failed: {}", e.toString());
                    return Mono.empty();
                }))
                .subscribe();
        running.set(true);
    }

    /** One poll. Public so a test can drive it without waiting for the timer. */
    public Mono<Void> publishBatch() {
        return outbox.findPending(BATCH).concatMap(this::publishOne).then();
    }

    private Mono<Void> publishOne(Document row) {
        OutboundEvent event = new OutboundEvent(row.getString("event_id"), row.getString("event_type"), row.getString("topic"),
                row.getString("key"), row.getString("payment_id"), row.getString("request_id"), row.getString("traceparent"),
                row.getString("event_json"), false);
        AtomicInteger attempt = new AtomicInteger();
        return Mono.defer(() -> send(event, attempt.incrementAndGet()))
                .retryWhen(Retry.fixedDelay(Math.max(props.retry().attempts() - 1, 0), Duration.ofMillis(props.retry().backoffMs()))
                        .onRetryExhaustedThrow((spec, signal) -> signal.failure()))
                .flatMap(r -> published(row, event, r, attempt.get()))
                .onErrorResume(e -> failedRound(row, event, attempt.get(), e));
    }

    private Mono<Void> published(Document row, OutboundEvent event, SenderResult<String> r, int attempts) {
        int partition = r.recordMetadata().partition();
        long offset = r.recordMetadata().offset();
        String decisionId = row.getString("decision_id");
        Mono<Void> bookkeeping = outbox.markPublished(row.getString("_id"), partition, offset, attempts);
        if (decisionId != null) {
            bookkeeping = bookkeeping.then(decisions.markPublished(decisionId, partition, offset)
                    .flatMap(d -> audit.record(new Ctx(event.requestId(), event.paymentId(), event.eventId(), event.traceparent()),
                                    "DECISION_PUBLISHED", "REVIEW", "SUCCESS", "USER", d.reviewerUserId(), d.decision() + " sent to the orchestrator",
                                    Map.of("decision_id", decisionId, "partition", partition, "offset", offset, "attempts", attempts))
                            .doOnSuccess(v -> stream.publish("decision.progress", Map.of("decision_id", decisionId, "case_id", d.caseId(),
                                    "status", d.status().name())))));
        }
        return bookkeeping.doOnSuccess(v -> log.info("published requestId={} paymentId={} topic={} eventId={} partition={} offset={} attempt={}",
                event.requestId(), event.paymentId(), event.topic(), event.eventId(), partition, offset, attempts));
    }

    private Mono<Void> failedRound(Document row, OutboundEvent event, int attempts, Throwable cause) {
        log.error("send failed requestId={} topic={} eventId={} attempts={} cause={}; will retry later", event.requestId(), event.topic(),
                event.eventId(), attempts, cause.toString());
        return outbox.retryLater(row.getString("_id"), cause.toString(), attempts, PAUSE_AFTER_FAILED_ROUND_MS)
                .then(audit.record(new Ctx(event.requestId(), event.paymentId(), event.eventId(), event.traceparent()), "SEND_FAILED", "KAFKA",
                        "FAILURE", "send to " + event.topic() + " failed after " + attempts + " attempts; will retry",
                        Map.of("topic", event.topic(), "attempts", attempts)))
                .onErrorResume(x -> Mono.empty());
    }

    private Mono<SenderResult<String>> send(OutboundEvent e, int attempt) {
        ProducerRecord<String, String> record = new ProducerRecord<>(e.topic(), e.key(), e.json());
        header(record, "event_type", e.eventType());
        header(record, "schema_version", "1.0.0");
        header(record, "content-type", "application/json");
        header(record, "x-request-id", e.requestId());
        header(record, "x-payment-id", e.paymentId());
        header(record, "traceparent", e.traceparent());
        header(record, "x-attempt", Integer.toString(attempt));
        header(record, "x-synthetic", "true");
        return sender.send(Mono.just(SenderRecord.create(record, e.eventId()))).next()
                .flatMap(r -> r.exception() == null ? Mono.just(r) : Mono.error(r.exception()));
    }

    private static void header(ProducerRecord<String, String> r, String name, String value) {
        if (value != null) {
            r.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
        }
    }

    @Override
    public void stop() {
        if (subscription != null) {
            subscription.dispose();
        }
        sender.close();
        running.set(false);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }
}

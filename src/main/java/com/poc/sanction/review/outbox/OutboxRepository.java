package com.poc.sanction.review.outbox;

import com.poc.sanction.review.util.Ids;
import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import org.bson.Document;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Collection {@code outbox}: events that must be sent, written in the same transaction as the state change. */
@Repository
public class OutboxRepository {

    public static final String COLLECTION = "outbox";
    public static final String PENDING = "PENDING";
    public static final String PUBLISHED = "PUBLISHED";
    public static final String FAILED = "FAILED";

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public OutboxRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    public Mono<Void> enqueue(OutboundEvent e) {
        return enqueue(e, Map.of());
    }

    /** @param extra more fields stored with the row, for example decision_id, so the relay knows what to update after sending */
    public Mono<Void> enqueue(OutboundEvent e, Map<String, Object> extra) {
        Document row = new Document("_id", "obx_" + Ids.ulid(clock.instant()))
                .append("status", PENDING)
                .append("topic", e.topic())
                .append("key", e.key())
                .append("event_id", e.eventId())
                .append("event_type", e.eventType())
                .append("payment_id", e.paymentId())
                .append("request_id", e.requestId())
                .append("traceparent", e.traceparent())
                .append("event_json", e.json())
                .append("expects_response", e.expectsResponse())
                .append("attempts", 0)
                .append("created_at", clock.instant());
        extra.forEach(row::append);
        return mongo.insert(row, COLLECTION).then();
    }

    /** Oldest first, so events of one payment keep their order. A row that failed recently waits until next_attempt_at. */
    public Flux<Document> findPending(int limit) {
        Query q = new Query(Criteria.where("status").is(PENDING).orOperator(Criteria.where("next_attempt_at").exists(false),
                Criteria.where("next_attempt_at").lte(clock.instant()))).with(Sort.by("created_at", "_id")).limit(limit);
        return mongo.find(q, Document.class, COLLECTION);
    }

    public Flux<Document> findByEventId(String eventId) {
        return mongo.find(new Query(Criteria.where("event_id").is(eventId)).with(Sort.by("created_at")),
                Document.class, COLLECTION);
    }

    public Mono<Void> markPublished(String id, int partition, long offset, int attempts) {
        Update u = new Update().set("status", PUBLISHED).set("partition", partition).set("offset", offset)
                .set("attempts", attempts).set("published_at", Instant.now(clock));
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(id)), u, COLLECTION).then();
    }

    /**
     * All attempts failed this round: keep the row PENDING (the stored event is republished unchanged, same event_id) and try again later.
     * Nothing is ever dropped.
     */
    public Mono<Void> retryLater(String id, String reason, int attempts, long delayMs) {
        Update u = new Update().set("failure", reason).set("attempts", attempts)
                .set("next_attempt_at", clock.instant().plusMillis(delayMs)).inc("failed_rounds", 1);
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(id)), u, COLLECTION).then();
    }

    public Mono<Void> markFailed(String id, String reason, int attempts) {
        Update u = new Update().set("status", FAILED).set("failure", reason).set("attempts", attempts);
        return mongo.updateFirst(Query.query(Criteria.where("_id").is(id)), u, COLLECTION).then();
    }
}

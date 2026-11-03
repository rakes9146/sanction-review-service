package com.poc.sanction.review.repository;

import com.poc.sanction.review.domain.DecisionStatus;
import com.poc.sanction.review.domain.ReviewDecision;
import java.time.Clock;
import java.time.Instant;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Collection {@code review_decisions}. */
@Repository
public class ReviewDecisionRepository {

    private static final FindAndModifyOptions RETURN_NEW = FindAndModifyOptions.options().returnNew(true);

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public ReviewDecisionRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    /** Fails with DuplicateKeyException when {case_id, idempotency_key} already exists. */
    public Mono<ReviewDecision> insert(ReviewDecision decision) {
        return mongo.insert(decision);
    }

    public Mono<ReviewDecision> findById(String decisionId) {
        return mongo.findById(decisionId, ReviewDecision.class);
    }

    public Mono<ReviewDecision> findByCaseAndKey(String caseId, String idempotencyKey) {
        return mongo.findOne(Query.query(Criteria.where("case_id").is(caseId).and("idempotency_key").is(idempotencyKey)),
                ReviewDecision.class);
    }

    /** PENDING_PUBLICATION -> PENDING_PROCESSING once the relay has published the command. Guarded: never moves a decision backwards. */
    public Mono<ReviewDecision> markPublished(String decisionId, int partition, long offset) {
        Query q = Query.query(Criteria.where("_id").is(decisionId).and("status").is(DecisionStatus.PENDING_PUBLICATION.name()));
        Update u = new Update().set("status", DecisionStatus.PENDING_PROCESSING.name()).set("partition", partition)
                .set("offset", offset).set("published_at", clock.instant()).set("updated_at", clock.instant());
        return mongo.findAndModify(q, u, RETURN_NEW, ReviewDecision.class);
    }

    /**
     * The orchestrator's answer. Allowed from PENDING_PUBLICATION (the answer beat our own bookkeeping), PENDING_PROCESSING and NO_RESPONSE
     * (a late answer). Empty result = already final: a duplicate or out-of-order event, ignored.
     */
    public Mono<ReviewDecision> applyAnswer(String decisionId, DecisionStatus result, String reasonNotApplied, String paymentState,
                                            Long paymentVersion) {
        Query q = Query.query(Criteria.where("_id").is(decisionId).and("status").in(
                DecisionStatus.OPEN_FOR_ANSWER.stream().map(Enum::name).toList()));
        Update u = new Update().set("status", result.name()).set("not_applied_reason", reasonNotApplied)
                .set("payment_state", paymentState).set("payment_version_after", paymentVersion).set("updated_at", clock.instant());
        return mongo.findAndModify(q, u, RETURN_NEW, ReviewDecision.class);
    }

    /** PENDING_PROCESSING for longer than the timeout -> NO_RESPONSE (guarded, so only one caller wins). */
    public Mono<ReviewDecision> markNoResponse(String decisionId) {
        Query q = Query.query(Criteria.where("_id").is(decisionId).and("status").is(DecisionStatus.PENDING_PROCESSING.name()));
        Update u = new Update().set("status", DecisionStatus.NO_RESPONSE.name()).set("updated_at", clock.instant());
        return mongo.findAndModify(q, u, RETURN_NEW, ReviewDecision.class);
    }

    public Flux<ReviewDecision> findWaitingSince(Instant cutoff) {
        return mongo.find(Query.query(Criteria.where("status").is(DecisionStatus.PENDING_PROCESSING.name())
                .and("published_at").lt(cutoff)), ReviewDecision.class);
    }
}

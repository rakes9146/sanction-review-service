package com.poc.sanction.review.repository;

import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.domain.ReviewCase;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Collection {@code review_cases}. Every state change is a findAndModify with a condition (status, owner, row version), so two officers
 * clicking at the same time cannot both win: the loser gets an empty result and the service answers 409.
 */
@Repository
public class ReviewCaseRepository {

    private static final FindAndModifyOptions RETURN_NEW = FindAndModifyOptions.options().returnNew(true);

    private final ReactiveMongoTemplate mongo;
    private final Clock clock;

    public ReviewCaseRepository(ReactiveMongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    /** Fails with DuplicateKeyException if the case id exists (a duplicate review.requested event). */
    public Mono<ReviewCase> insert(ReviewCase reviewCase) {
        return mongo.insert(reviewCase);
    }

    public Mono<ReviewCase> findById(String caseId) {
        return mongo.findById(caseId, ReviewCase.class);
    }

    /** The case of a payment that is not closed yet, if any. */
    public Flux<ReviewCase> findOpenByPayment(String paymentId) {
        return mongo.find(Query.query(Criteria.where("payment_id").is(paymentId).and("status").ne(CaseStatus.CLOSED.name())),
                ReviewCase.class);
    }

    // ---------------------------------------------------------------- queue

    /** Free-text search: a case-insensitive "contains" on payment id, transaction reference, case id and the two party names. */
    private static Criteria search(String q) {
        String text = q.trim();
        String pattern = java.util.regex.Pattern.quote(text.length() > 100 ? text.substring(0, 100) : text);
        return new Criteria().orOperator(Criteria.where("payment_id").regex(pattern, "i"), Criteria.where("txn_ref").regex(pattern, "i"),
                Criteria.where("_id").regex(pattern, "i"), Criteria.where("parties.debtor").regex(pattern, "i"),
                Criteria.where("parties.creditor").regex(pattern, "i"));
    }

    /** qaOutcome: CONFIRMED or ESCALATED, or PENDING for a QA case nobody has validated yet. */
    private static Criteria filter(String status, String tier, String assignee, String q, String aiLevel, String qaOutcome) {
        Criteria c = new Criteria();
        List<Criteria> parts = new java.util.ArrayList<>();
        if (status != null && !status.isBlank()) {
            parts.add(Criteria.where("status").is(status));
        }
        if (tier != null && !tier.isBlank()) {
            parts.add(Criteria.where("tier").is(tier));
        }
        if (assignee != null && !assignee.isBlank()) {
            parts.add(Criteria.where("claimed_by").is(assignee));
        }
        if (q != null && !q.isBlank()) {
            parts.add(search(q));
        }
        if (aiLevel != null && !aiLevel.isBlank()) {
            parts.add(Criteria.where("ai_level").is(aiLevel));
        }
        if (qaOutcome != null && !qaOutcome.isBlank()) {
            parts.add("PENDING".equals(qaOutcome) ? Criteria.where("tier").is("QA").and("qa_outcome").isNull()
                    : Criteria.where("qa_outcome").is(qaOutcome));
        }
        return parts.isEmpty() ? c : c.andOperator(parts);
    }

    /** HIGH priority first, then the earliest due time. */
    public Flux<ReviewCase> list(String status, String tier, String assignee, String search, String aiLevel, String qaOutcome, int page,
                                 int size) {
        Query q = new Query(filter(status, tier, assignee, search, aiLevel, qaOutcome)).with(Sort.by("priority_rank", "due_at", "_id"))
                .with(PageRequest.of(page, size, Sort.by("priority_rank", "due_at", "_id")));
        return mongo.find(q, ReviewCase.class);
    }

    public Mono<Long> count(String status, String tier, String assignee, String search, String aiLevel, String qaOutcome) {
        return mongo.count(new Query(filter(status, tier, assignee, search, aiLevel, qaOutcome)), ReviewCase.class);
    }

    /** QA cases (payments the AI released) grouped by AI level and validation outcome: [{_id: {ai_level, qa_outcome}, n}]. */
    public Flux<org.bson.Document> aiClearedCounts() {
        var agg = org.springframework.data.mongodb.core.aggregation.Aggregation.newAggregation(
                org.springframework.data.mongodb.core.aggregation.Aggregation.match(Criteria.where("tier").is("QA")),
                org.springframework.data.mongodb.core.aggregation.Aggregation.group("ai_level", "qa_outcome").count().as("n"));
        return mongo.aggregate(agg, "review_cases", org.bson.Document.class);
    }

    // ---------------------------------------------------------------- guarded changes

    private static Update stamp(Update u, Clock clock) {
        return u.inc("version", 1).set("updated_at", clock.instant());
    }

    /** OPEN -> CLAIMED, only if still OPEN. Empty result = somebody else was faster (or the case is not claimable). */
    public Mono<ReviewCase> claim(String caseId, String userId, Map<String, Object> timelineEntry) {
        Query q = Query.query(Criteria.where("_id").is(caseId).and("status").is(CaseStatus.OPEN.name()));
        Update u = stamp(new Update().set("status", CaseStatus.CLAIMED.name()).set("claimed_by", userId)
                .set("claimed_at", clock.instant()).push("timeline", timelineEntry), clock);
        return mongo.findAndModify(q, u, RETURN_NEW, ReviewCase.class);
    }

    /** CLAIMED -> OPEN, only for the officer who holds the claim. */
    public Mono<ReviewCase> release(String caseId, String userId, Map<String, Object> timelineEntry) {
        Query q = Query.query(Criteria.where("_id").is(caseId).and("status").is(CaseStatus.CLAIMED.name()).and("claimed_by").is(userId));
        Update u = stamp(new Update().set("status", CaseStatus.OPEN.name()).unset("claimed_by").unset("claimed_at")
                .push("timeline", timelineEntry), clock);
        return mongo.findAndModify(q, u, RETURN_NEW, ReviewCase.class);
    }

    /**
     * CLAIMED by this user at this row version -> DECISION_PENDING. The version guard means a second submit that raced with the first
     * finds the case already changed and gets an empty result.
     */
    public Mono<ReviewCase> startDecision(ReviewCase current, String userId, Map<String, Object> timelineEntry) {
        Query q = Query.query(Criteria.where("_id").is(current.caseId()).and("version").is(current.version())
                .and("status").is(CaseStatus.CLAIMED.name()).and("claimed_by").is(userId));
        Update u = stamp(new Update().set("status", CaseStatus.DECISION_PENDING.name()).push("timeline", timelineEntry), clock);
        return mongo.findAndModify(q, u, RETURN_NEW, ReviewCase.class);
    }

    /** Unconditional change by id (status events from the orchestrator are the truth). */
    public Mono<ReviewCase> update(String caseId, Update update) {
        return mongo.findAndModify(Query.query(Criteria.where("_id").is(caseId)), stamp(update, clock), RETURN_NEW, ReviewCase.class);
    }
}

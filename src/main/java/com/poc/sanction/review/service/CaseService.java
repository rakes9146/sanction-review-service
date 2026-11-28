package com.poc.sanction.review.service;

import com.poc.sanction.review.audit.AuditPublisher;
import com.poc.sanction.review.audit.AuditPublisher.Ctx;
import com.poc.sanction.review.config.ReviewProperties;
import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.domain.DecisionStatus;
import com.poc.sanction.review.domain.ReviewCase;
import com.poc.sanction.review.messaging.Env;
import com.poc.sanction.review.messaging.PoisonEventException;
import com.poc.sanction.review.repository.ReviewCaseRepository;
import com.poc.sanction.review.repository.ReviewDecisionRepository;
import com.poc.sanction.review.web.ApiException;
import com.poc.sanction.review.web.dto.CaseDetail;
import com.poc.sanction.review.web.dto.AiClearedSummary;
import com.poc.sanction.review.web.dto.CaseSummary;
import com.poc.sanction.review.web.dto.PageResponse;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Cases: created from review.requested.v1, listed / viewed / claimed through REST, and moved on by the orchestrator's status events.
 * The orchestrator owns the payment; this service only owns the case and the officer's decisions.
 */
@Service
public class CaseService {

    private static final Logger log = LoggerFactory.getLogger(CaseService.class);

    private final ReviewCaseRepository cases;
    private final ReviewDecisionRepository decisions;
    private final AuditPublisher audit;
    private final StreamBus stream;
    private final ReviewProperties props;
    private final ObjectMapper mapper;
    private final Clock clock;

    public CaseService(ReviewCaseRepository cases, ReviewDecisionRepository decisions, AuditPublisher audit, StreamBus stream,
                       ReviewProperties props, ObjectMapper mapper, Clock clock) {
        this.cases = cases;
        this.decisions = decisions;
        this.audit = audit;
        this.stream = stream;
        this.props = props;
        this.mapper = mapper;
        this.clock = clock;
    }

    Map<String, Object> entry(String action, String by, String detail) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("at", clock.instant());
        m.put("action", action);
        m.put("by", by);
        m.put("detail", detail);
        return m;
    }

    static Ctx ctx(ReviewCase c, String causationId) {
        return new Ctx(c.requestId(), c.paymentId(), causationId, c.traceparent());
    }

    // =================================================================================================================== Kafka

    /** review.requested.v1: a new case, or (same case id) a refresh / re-open after an RFI reply. */
    public Mono<Void> onReviewRequested(Env env) {
        JsonNode p = env.payload();
        if (!p.path("case_id").isString()) {
            throw new PoisonEventException("missing payload field: case_id");
        }
        String caseId = p.path("case_id").asString();
        // refresh/create complete empty, so switchIfEmpty on them would wrongly fall through to create: decide on the lookup first
        return cases.findById(caseId).map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty())
                .flatMap(found -> found.isPresent() ? refresh(found.get(), env) : create(env, caseId));
    }

    private Mono<Void> create(Env env, String caseId) {
        JsonNode p = env.payload();
        Instant now = clock.instant();
        List<String> floors = new ArrayList<>();
        p.path("floors").forEach(f -> floors.add(f.asString()));
        QueuePriority priority = QueuePriority.of(floors, props.highPriorityFloors(), floors.contains("G-05"));
        Instant due = p.path("due_at").isString() ? Instant.parse(p.path("due_at").asString())
                : now.plusSeconds(3600L * props.defaultDueHours());
        ReviewCase created = new ReviewCase(caseId, env.requestId(), env.paymentId(), p.path("txn_ref").asString(null),
                p.path("format").asString(null), map(p.path("amount")), map(p.path("parties")), p.path("tier").asString("L3"),
                priority.name(), priority.rank(), list(p.path("reasons")), floors,
                p.path("alert_score").isNumber() ? p.path("alert_score").asDouble() : null, p.path("screening_outcome").asString(null),
                map(p.path("case_pack")), list(p.path("hits")), p.path("ai_summary_ref").asString(null), CaseStatus.OPEN, null, null,
                p.path("payment_version").asLong(0), due, false, 0, new ArrayList<>(List.of(entry("CASE_CREATED", "system",
                        "tier " + p.path("tier").asString("L3")))), env.eventId(), env.traceparent(), now, now,
                p.path("ai_level").asString(null), null, null, null);
        return cases.insert(created)
                .flatMap(c -> audit.record(ctx(c, env.eventId()), "CASE_CREATED", "CASE", "SUCCESS", c.tier() + " case created",
                                Map.of("case_id", caseId, "tier", c.tier(), "priority", c.priority(), "floors", c.floors()))
                        .doOnSuccess(v -> stream.publish("case.created", Map.of("case_id", caseId, "status", c.status().name(),
                                "tier", c.tier(), "priority", c.priority()))))
                .doOnSuccess(v -> log.info("case created requestId={} paymentId={} caseId={} tier={} priority={}", env.requestId(),
                        env.paymentId(), caseId, p.path("tier").asString("L3"), priority.name()));
    }

    /** The same case id again: re-open after an RFI reply, otherwise only refresh the payment version the UI must quote. */
    private Mono<Void> refresh(ReviewCase existing, Env env) {
        long pv = env.payload().path("payment_version").asLong(existing.paymentVersion());
        if (existing.status() == CaseStatus.RFI_WAITING) {
            return reopen(existing, pv, env.eventId(), env.payload().path("due_at").asString(null));
        }
        Update u = new Update().max("payment_version", pv).set("source_event_id", env.eventId()).set("traceparent", env.traceparent());
        return cases.update(existing.caseId(), u).then();
    }

    /** RFI_WAITING -> OPEN, flagged as an RFI reply. The timeline of the case is kept. */
    private Mono<Void> reopen(ReviewCase c, long paymentVersion, String causationId, String dueAt) {
        Update u = new Update().set("status", CaseStatus.OPEN.name()).set("rfi_reply", true).max("payment_version", paymentVersion)
                .unset("claimed_by").unset("claimed_at").push("timeline", entry("RFI_REPLY_RECEIVED", "system", "payment is back in L3 review"));
        if (dueAt != null) {
            u.set("due_at", Instant.parse(dueAt));
        }
        return cases.update(c.caseId(), u)
                .flatMap(updated -> audit.record(ctx(updated, causationId), "RFI_REPLY_RECEIVED", "CASE", "SUCCESS", "case re-queued after RFI",
                                Map.of("case_id", c.caseId()))
                        .doOnSuccess(v -> stream.publish("case.updated", Map.of("case_id", c.caseId(), "status", "OPEN", "rfi_reply", true))));
    }

    /** review.status.v1: the orchestrator says whether the officer's decision was applied. */
    public Mono<Void> onReviewStatus(Env env) {
        JsonNode p = env.payload();
        String decisionId = p.path("decision_id").asString(null);
        String result = p.path("result").asString("");
        if (decisionId == null || (!result.equals("APPLIED") && !result.equals("NOT_APPLIED"))) {
            throw new PoisonEventException("review.status needs decision_id and result APPLIED or NOT_APPLIED");
        }
        DecisionStatus status = DecisionStatus.valueOf(result);
        String reason = p.path("reason_not_applied").asString(null);
        String paymentState = p.path("payment_state").asString(null);
        Long paymentVersion = p.path("payment_version").isNumber() ? p.path("payment_version").asLong() : null;
        return decisions.applyAnswer(decisionId, status, reason, paymentState, paymentVersion)
                .flatMap(decision -> cases.findById(decision.caseId()).flatMap(c -> {
                    CaseStatus next = CaseStateMachine.afterAnswer(status == DecisionStatus.APPLIED, paymentState, c.claimedBy());
                    Update u = new Update().set("status", next.name()).push("timeline", entry(
                            status == DecisionStatus.APPLIED ? "DECISION_APPLIED" : "DECISION_NOT_APPLIED", "orchestrator",
                            status == DecisionStatus.APPLIED ? decision.decision() + " -> " + paymentState : reason));
                    if (paymentVersion != null) {
                        u.set("payment_version", paymentVersion);
                    }
                    if (next == CaseStatus.OPEN) {
                        u.unset("claimed_by").unset("claimed_at");
                    }
                    String action = status == DecisionStatus.APPLIED ? "DECISION_APPLIED" : "DECISION_NOT_APPLIED";
                    return cases.update(c.caseId(), u).flatMap(updated -> audit.record(ctx(updated, env.eventId()), action, "REVIEW",
                                    status == DecisionStatus.APPLIED ? "SUCCESS" : "REJECTED", "USER", decision.reviewerUserId(),
                                    action.toLowerCase().replace('_', ' ') + " for " + decision.decision(),
                                    reason == null ? Map.of("decision_id", decisionId, "case_status", next.name())
                                            : Map.of("decision_id", decisionId, "case_status", next.name(), "reason", reason))
                            .doOnSuccess(v -> {
                                Map<String, Object> progress = new LinkedHashMap<>();
                                progress.put("decision_id", decisionId);
                                progress.put("case_id", c.caseId());
                                progress.put("status", status.name());
                                progress.put("not_applied_reason", reason);
                                progress.put("payment_state", paymentState);
                                stream.publish("decision.progress", progress);
                                stream.publish("case.updated", Map.of("case_id", c.caseId(), "status", next.name()));
                            }));
                }))
                .doOnSuccess(v -> log.info("review status requestId={} decisionId={} result={}", env.requestId(), decisionId, result));
    }

    /** payment.status.v1: keep the quoted payment version current, and re-open a case whose RFI window ended. */
    public Mono<Void> onPaymentStatus(Env env) {
        JsonNode p = env.payload();
        long pv = p.path("payment_version").asLong(0);
        String state = p.path("state").asString("");
        return cases.findOpenByPayment(env.paymentId()).concatMap(c -> {
            if ("REVIEW_PENDING_L3".equals(state) && c.status() == CaseStatus.RFI_WAITING) {
                return reopen(c, pv, env.eventId(), null);
            }
            return cases.update(c.caseId(), new Update().max("payment_version", pv)).then();
        }).then();
    }

    // =================================================================================================================== REST

    /** 403, and an AUTH_DENIED audit event (best effort: a failed audit must not hide the 403). */
    <T> Mono<T> denied(UserContext user, String what) {
        return audit.record(new Ctx(null, "auth", null, null), "AUTH_DENIED", "AUTH", "REJECTED", "USER", user.userId(),
                        "access denied: " + what, Map.of("needed", what, "roles", new ArrayList<>(user.roles())))
                .onErrorResume(e -> Mono.empty())
                .then(Mono.<T>error(ApiException.forbidden("role not allowed to " + what)));
    }

    public Mono<PageResponse<CaseSummary>> list(UserContext user, String status, String tier, String assignee, String search, String aiLevel,
                                                String qaOutcome, int page, int size) {
        if (!user.canView()) {
            return denied(user, "view the queue");
        }
        int safeSize = Math.min(Math.max(size, 1), 100);
        int safePage = Math.max(page, 0);
        Instant now = clock.instant();
        return Mono.zip(cases.list(status, tier, assignee, search, aiLevel, qaOutcome, safePage, safeSize).map(c -> CaseSummary.of(c, now)).collectList(),
                        cases.count(status, tier, assignee, search, aiLevel, qaOutcome))
                .map(t -> new PageResponse<>(t.getT1(), safePage, safeSize, t.getT2()));
    }

    /** How many payments the AI released are waiting for a human check, and how the checks came out (monitoring view for the UI). */
    public Mono<AiClearedSummary> aiClearedSummary(UserContext user) {
        if (!user.canView()) {
            return denied(user, "view the AI-cleared summary");
        }
        return cases.aiClearedCounts().collectList().map(AiClearedSummary::of);
    }

    /** The full case pack. Every view by an officer is audited (CASE_VIEWED). */
    public Mono<ReviewCase> view(UserContext user, String caseId) {
        if (!user.canView()) {
            return denied(user, "view a case");
        }
        return load(caseId).flatMap(c -> audit.record(ctx(c, null), "CASE_VIEWED", "CASE", "SUCCESS", "USER", user.userId(),
                "case pack viewed", Map.of("case_id", caseId)).thenReturn(c));
    }

    Mono<ReviewCase> load(String caseId) {
        return cases.findById(caseId).switchIfEmpty(Mono.error(() -> ApiException.notFound("case " + caseId + " does not exist")));
    }

    public Mono<ReviewCase> claim(UserContext user, String caseId) {
        if (!user.isOfficer()) {
            return denied(user, "claim a case");
        }
        return cases.claim(caseId, user.userId(), entry("CASE_CLAIMED", user.userId(), null))
                // we won the claim: audit it and tell the UI
                .flatMap(c -> audit.record(ctx(c, null), "CASE_CLAIMED", "CASE", "SUCCESS", "USER", user.userId(), "case claimed",
                                Map.of("case_id", caseId))
                        .doOnSuccess(v -> stream.publish("case.updated", Map.of("case_id", caseId, "status", "CLAIMED",
                                "claimed_by", user.userId())))
                        .thenReturn(c))
                // nothing matched: not found, claimed by someone else, or not claimable. Claiming your own case again is fine.
                .switchIfEmpty(Mono.defer(() -> load(caseId).flatMap(c ->
                        c.status() == CaseStatus.CLAIMED && user.userId().equals(c.claimedBy()) ? Mono.just(c)
                                : Mono.<ReviewCase>error(ApiException.conflict(c.status() == CaseStatus.CLAIMED
                                        ? "already claimed by " + c.claimedBy() : "case is " + c.status() + ", it cannot be claimed")))));
    }

    public Mono<ReviewCase> release(UserContext user, String caseId) {
        if (!user.isOfficer()) {
            return denied(user, "release a claim");
        }
        return cases.release(caseId, user.userId(), entry("CASE_CLAIM_RELEASED", user.userId(), null))
                .flatMap(c -> audit.record(ctx(c, null), "CASE_CLAIM_RELEASED", "CASE", "SUCCESS", "USER", user.userId(), "claim released",
                                Map.of("case_id", caseId))
                        .doOnSuccess(v -> stream.publish("case.updated", Map.of("case_id", caseId, "status", "OPEN")))
                        .thenReturn(c))
                .switchIfEmpty(Mono.defer(() -> load(caseId).flatMap(c -> Mono.<ReviewCase>error(ApiException.conflict(
                        "you do not hold the claim on this case (status " + c.status() + ")")))));
    }

    // =================================================================================================================== helpers

    @SuppressWarnings("unchecked")
    private Map<String, Object> map(JsonNode node) {
        return node.isObject() ? mapper.convertValue(node, Map.class) : null;
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> list(JsonNode node) {
        return node.isArray() ? mapper.convertValue(node, List.class) : new ArrayList<>();
    }

    ReviewCaseRepository cases() {
        return cases;
    }
}

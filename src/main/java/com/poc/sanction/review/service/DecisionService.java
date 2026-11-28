package com.poc.sanction.review.service;

import com.poc.sanction.review.audit.AuditPublisher;
import com.poc.sanction.review.config.ReviewProperties;
import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.domain.DecisionStatus;
import com.poc.sanction.review.domain.ReviewCase;
import com.poc.sanction.review.domain.ReviewDecision;
import com.poc.sanction.review.domain.Roles;
import com.poc.sanction.review.messaging.Topics;
import com.poc.sanction.review.outbox.EventFactory;
import com.poc.sanction.review.outbox.OutboundEvent;
import com.poc.sanction.review.outbox.OutboxRepository;
import com.poc.sanction.review.repository.ReviewCaseRepository;
import com.poc.sanction.review.repository.ReviewDecisionRepository;
import com.poc.sanction.review.util.Ids;
import com.poc.sanction.review.web.ApiException;
import com.poc.sanction.review.web.dto.DecisionAccepted;
import com.poc.sanction.review.web.dto.DecisionCommandPayload;
import com.poc.sanction.review.web.dto.DecisionRequest;
import com.poc.sanction.review.web.dto.DecisionView;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;
import org.springframework.transaction.reactive.TransactionalOperator;
import reactor.core.publisher.Mono;

/**
 * Submitting a decision (service skill section 6). The order of the checks is part of the contract:
 * 1 input shape (400) -> 2 role (403) -> 3 rate limit (429) -> 4 case exists (404) -> 5 idempotency replay (same body = same answer, other body = 409)
 * -> 6 decision allowed for this tier (400) -> 7 case claimed by this user (409) -> 8 If-Match = last known payment version (412)
 * -> 9 ONE Mongo transaction: decision row + case DECISION_PENDING + timeline + outbox row (+ audit). Then 202.
 * Nothing here calls the orchestrator: the outbox relay publishes the command, and review.status.v1 brings the answer back.
 */
@Service
public class DecisionService {

    private static final Logger log = LoggerFactory.getLogger(DecisionService.class);

    private static final Set<String> L3_DECISIONS = Set.of("RELEASE", "REJECT", "BLOCK", "REQUEST_INFO");
    private static final Set<String> QA_DECISIONS = Set.of("QA_CONFIRM", "QA_ESCALATE");
    private static final Pattern UUID_SHAPE = Pattern.compile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
    private static final int MIN_REASON = 10;

    private final CaseService caseService;
    private final ReviewCaseRepository cases;
    private final ReviewDecisionRepository decisions;
    private final OutboxRepository outbox;
    private final EventFactory events;
    private final AuditPublisher audit;
    private final StreamBus stream;
    private final DecisionRateLimiter limiter;
    private final ReviewProperties props;
    private final TransactionalOperator tx;
    private final Clock clock;

    public DecisionService(CaseService caseService, ReviewCaseRepository cases, ReviewDecisionRepository decisions, OutboxRepository outbox,
                           EventFactory events, AuditPublisher audit, StreamBus stream, DecisionRateLimiter limiter, ReviewProperties props,
                           TransactionalOperator tx, Clock clock) {
        this.caseService = caseService;
        this.cases = cases;
        this.decisions = decisions;
        this.outbox = outbox;
        this.events = events;
        this.audit = audit;
        this.stream = stream;
        this.limiter = limiter;
        this.props = props;
        this.tx = tx;
        this.clock = clock;
    }

    public Mono<DecisionAccepted> submit(UserContext user, String caseId, String idempotencyKey, String ifMatch, DecisionRequest body) {
        // 1. the shape of the request
        if (idempotencyKey == null || !UUID_SHAPE.matcher(idempotencyKey).matches()) {
            return Mono.error(ApiException.badRequest("header Idempotency-Key is required and must be a UUID"));
        }
        if (body == null || body.decision() == null || body.decision().isBlank()) {
            return Mono.error(ApiException.badRequest("decision is required"));
        }
        if (body.reason() == null || body.reason().strip().length() < MIN_REASON) {
            return Mono.error(ApiException.badRequest("reason is required, at least " + MIN_REASON + " characters"));
        }
        if ("REQUEST_INFO".equals(body.decision()) && (body.rfiText() == null || body.rfiText().isBlank())) {
            return Mono.error(ApiException.badRequest("rfi_text is required for REQUEST_INFO"));
        }
        Long expectedVersion = parseIfMatch(ifMatch);
        if (expectedVersion == null) {
            return Mono.error(ApiException.badRequest("header If-Match is required: the ETag of the case you looked at"));
        }
        // 2. role (the service layer checks it, not only the filter chain)
        if (!user.isOfficer()) {
            return caseService.denied(user, "submit a decision");
        }
        // 3. rate limit
        if (!limiter.tryAcquire(user.userId())) {
            return Mono.error(ApiException.tooManyRequests("at most " + props.decisionsPerMinute() + " decisions per minute"));
        }
        String hash = hash(body);
        // 4 + 5
        return caseService.load(caseId).flatMap(c -> decisions.findByCaseAndKey(caseId, idempotencyKey)
                .flatMap(previous -> replay(previous, hash))
                .switchIfEmpty(Mono.defer(() -> createNew(user, c, idempotencyKey, expectedVersion, body, hash))));
    }

    /** Same key: the same body gets the ORIGINAL answer, another body is a client bug. */
    private Mono<DecisionAccepted> replay(ReviewDecision previous, String hash) {
        if (!previous.requestHash().equals(hash)) {
            return Mono.error(ApiException.conflict("this Idempotency-Key was already used with a different request body"));
        }
        return Mono.just(new DecisionAccepted(previous.decisionId(), previous.caseId(), DecisionStatus.PENDING_PUBLICATION.name()));
    }

    private Mono<DecisionAccepted> createNew(UserContext user, ReviewCase c, String key, long expectedVersion, DecisionRequest body, String hash) {
        boolean qa = "QA".equals(c.tier());
        // 6. which decisions fit this kind of case
        if (qa ? !QA_DECISIONS.contains(body.decision()) : !L3_DECISIONS.contains(body.decision())) {
            return Mono.error(ApiException.badRequest("decision " + body.decision() + " is not allowed for a " + c.tier() + " case; allowed: "
                    + (qa ? QA_DECISIONS : L3_DECISIONS)));
        }
        // 7. claimed by this user (or claim on decide when review.auto-claim is true: REVIEW-2)
        Mono<ReviewCase> claimed;
        if (c.status() == CaseStatus.OPEN && props.autoClaim()) {
            claimed = cases.claim(c.caseId(), user.userId(), caseService.entry("CASE_CLAIMED", user.userId(), "auto-claim on decide"))
                    .switchIfEmpty(Mono.error(ApiException.conflict("case was claimed by someone else just now")));
        } else if (c.status() == CaseStatus.CLAIMED && user.userId().equals(c.claimedBy())) {
            claimed = Mono.just(c);
        } else if (c.status() == CaseStatus.CLAIMED) {
            return Mono.error(ApiException.conflict("case is claimed by " + c.claimedBy()));
        } else {
            return Mono.error(ApiException.conflict(c.status() == CaseStatus.OPEN ? "claim the case before deciding"
                    : "case is " + c.status() + ", it cannot take a decision"));
        }
        return claimed.flatMap(current -> {
            // 8. early version guard (the orchestrator checks again)
            if (!qa && expectedVersion != current.paymentVersion()) {
                return Mono.<DecisionAccepted>error(ApiException.preconditionFailed("the payment moved on: you saw version " + expectedVersion
                        + ", it is now " + current.paymentVersion() + ". Reload the case."));
            }
            return qa ? recordQa(user, current, key, expectedVersion, body, hash) : submitToOrchestrator(user, current, key, expectedVersion, body, hash);
        });
    }

    /** 9. decision + case + outbox in ONE transaction. If any part fails, nothing is saved and nothing will be published. */
    private Mono<DecisionAccepted> submitToOrchestrator(UserContext user, ReviewCase c, String key, long expectedVersion, DecisionRequest body,
                                                        String hash) {
        Instant now = clock.instant();
        String decisionId = "dec_" + Ids.ulid(now);
        ReviewDecision decision = new ReviewDecision(decisionId, c.caseId(), c.paymentId(), c.requestId(), body.decision(), body.reason().strip(),
                body.rfiText(), user.userId(), Roles.L3_OFFICER, key, hash, expectedVersion, null, DecisionStatus.PENDING_PUBLICATION, null, null,
                null, null, null, now, null, now);
        Map<String, String> reviewer = new LinkedHashMap<>();
        reviewer.put("user_id", user.userId());
        reviewer.put("role", Roles.L3_OFFICER);
        DecisionCommandPayload command = new DecisionCommandPayload(decisionId, c.caseId(), body.decision(), body.reason().strip(), body.rfiText(),
                reviewer, expectedVersion, key, now.toString());
        OutboundEvent event = events.create(Topics.REVIEW_DECISION, "ReviewDecisionSubmitted", c.paymentId(), c.requestId(), c.sourceEventId(),
                c.traceparent(), command, false);

        Mono<DecisionAccepted> work = decisions.insert(decision)
                .then(cases.startDecision(c, user.userId(), caseService.entry("DECISION_SUBMITTED", user.userId(), body.decision())))
                .switchIfEmpty(Mono.error(ApiException.conflict("the case changed while you were deciding; reload it")))
                .then(outbox.enqueue(event, Map.of("decision_id", decisionId)))
                .then(audit.record(CaseService.ctx(c, event.eventId()), "DECISION_SUBMITTED", "REVIEW", "SUCCESS", "USER", user.userId(),
                        body.decision() + " submitted", Map.of("case_id", c.caseId(), "decision_id", decisionId, "decision", body.decision(),
                                "expected_payment_version", expectedVersion)))
                .thenReturn(new DecisionAccepted(decisionId, c.caseId(), DecisionStatus.PENDING_PUBLICATION.name()));
        return work.as(tx::transactional)
                .doOnSuccess(a -> announce(c.caseId(), decisionId, DecisionStatus.PENDING_PUBLICATION, "DECISION_PENDING"))
                .doOnSuccess(a -> log.info("decision submitted requestId={} paymentId={} caseId={} decisionId={} decision={} by={}", c.requestId(),
                        c.paymentId(), c.caseId(), decisionId, body.decision(), user.userId()))
                .onErrorResume(DuplicateKeyException.class, e -> decisions.findByCaseAndKey(c.caseId(), key)
                        .flatMap(previous -> replay(previous, hash)));        // two identical requests at once: the loser replays the winner
    }

    /** QA cases (a sample of AI clears): recorded here, final at once, never sent to the orchestrator and never holding money. */
    private Mono<DecisionAccepted> recordQa(UserContext user, ReviewCase c, String key, long expectedVersion, DecisionRequest body, String hash) {
        Instant now = clock.instant();
        String decisionId = "dec_" + Ids.ulid(now);
        ReviewDecision decision = new ReviewDecision(decisionId, c.caseId(), c.paymentId(), c.requestId(), body.decision(), body.reason().strip(),
                null, user.userId(), Roles.L3_OFFICER, key, hash, expectedVersion, null, DecisionStatus.APPLIED, null, "QA_RECORDED", null, null, null,
                now, null, now);
        Mono<DecisionAccepted> work = decisions.insert(decision)
                .then(cases.startDecision(c, user.userId(), caseService.entry("DECISION_SUBMITTED", user.userId(), body.decision())))
                .switchIfEmpty(Mono.error(ApiException.conflict("the case changed while you were deciding; reload it")))
                .then(cases.update(c.caseId(), new Update().set("status", CaseStatus.CLOSED.name())
                        .set("qa_outcome", "QA_CONFIRM".equals(body.decision()) ? "CONFIRMED" : "ESCALATED")
                        .set("validated_by", user.userId()).set("validated_at", now)
                        .push("timeline", caseService.entry("QA_RECORDED", user.userId(), body.decision()))))
                .then(audit.record(CaseService.ctx(c, null), "DECISION_SUBMITTED", "REVIEW", "SUCCESS", "USER", user.userId(),
                        body.decision() + " recorded (QA, no payment effect)", Map.of("case_id", c.caseId(), "decision_id", decisionId,
                                "decision", body.decision())))
                .thenReturn(new DecisionAccepted(decisionId, c.caseId(), DecisionStatus.PENDING_PUBLICATION.name()));
        return work.as(tx::transactional)
                .doOnSuccess(a -> announce(c.caseId(), decisionId, DecisionStatus.APPLIED, "CLOSED"))
                .onErrorResume(DuplicateKeyException.class, e -> decisions.findByCaseAndKey(c.caseId(), key).flatMap(previous -> replay(previous, hash)));
    }

    public Mono<DecisionView> progress(UserContext user, String caseId, String decisionId) {
        if (!user.canView()) {
            return caseService.denied(user, "view a decision");
        }
        return decisions.findById(decisionId).filter(d -> d.caseId().equals(caseId)).map(DecisionView::of)
                .switchIfEmpty(Mono.error(() -> ApiException.notFound("decision " + decisionId + " does not exist for case " + caseId)));
    }

    private void announce(String caseId, String decisionId, DecisionStatus status, String caseStatus) {
        stream.publish("decision.progress", Map.of("decision_id", decisionId, "case_id", caseId, "status", status.name()));
        stream.publish("case.updated", Map.of("case_id", caseId, "status", caseStatus));
    }

    // ---- helpers ----------------------------------------------------------------------------------------------------

    /** If-Match: "6", W/"6" or 6. Returns null when absent or not a number. */
    static Long parseIfMatch(String header) {
        if (header == null) {
            return null;
        }
        String v = header.strip();
        if (v.startsWith("W/")) {
            v = v.substring(2);
        }
        v = v.replace("\"", "").strip();
        try {
            return Long.parseLong(v);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Same decision + reason + rfi_text = same request. */
    static String hash(DecisionRequest b) {
        try {
            String text = b.decision() + "\n" + b.reason().strip() + "\n" + (b.rfiText() == null ? "" : b.rfiText().strip());
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}

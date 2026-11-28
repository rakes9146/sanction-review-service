package com.poc.sanction.review;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doReturn;

import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.domain.DecisionStatus;
import com.poc.sanction.review.domain.ReviewCase;
import com.poc.sanction.review.domain.ReviewDecision;
import com.poc.sanction.review.outbox.OutboundEvent;
import com.poc.sanction.review.outbox.OutboxRepository;
import com.poc.sanction.review.repository.ReviewCaseRepository;
import com.poc.sanction.review.repository.ReviewDecisionRepository;
import com.poc.sanction.review.support.Bus;
import com.poc.sanction.review.support.Bus.Seen;
import com.poc.sanction.review.support.Tokens;
import com.poc.sanction.review.util.Ids;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.result.method.annotation.RequestMappingHandlerMapping;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.mongodb.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;
import org.yaml.snakeyaml.Yaml;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import tools.jackson.databind.node.ObjectNode;

/**
 * End to end: real Kafka, MongoDB (replica set), real signed JWTs. The test plays the orchestrator: it sends review.requested.v1, reads the
 * decision commands, and answers with review.status.v1 / payment.status.v1. Run with ./gradlew integrationTest.
 */
@Tag("integration")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
@Testcontainers
class ReviewFlowIT {

    @Container
    static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:8")).withReplicaSet();
    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"));

    static Bus bus;

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.mongodb.uri", () -> MONGO.getReplicaSetUrl("review_db") + "?directConnection=true");
        r.add("review.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("review.consumer-concurrency", () -> "1");
        r.add("review.status-timeout-seconds", () -> "3");
        r.add("review.jwt-hs256-secret", () -> Tokens.SECRET);
        r.add("review.dev-auth-enabled", () -> "true");
        r.add("review.decisions-per-minute", () -> "200");               // the tests share a few users; the limit itself is tested with its own user
    }

    @Autowired WebTestClient web;
    @Autowired ReactiveMongoTemplate mongo;
    @Autowired ReviewCaseRepository cases;
    @Autowired ReviewDecisionRepository decisions;
    @Autowired @org.springframework.beans.factory.annotation.Qualifier("requestMappingHandlerMapping") RequestMappingHandlerMapping handlerMapping;
    @MockitoSpyBean OutboxRepository outbox;

    static final String ALICE = Tokens.mint("alice", "L3_OFFICER");
    static final String BOB = Tokens.mint("bob", "L3_OFFICER");
    static final String VIEWER = Tokens.mint("viewer1", "VIEWER");
    static final String ANALYST = Tokens.mint("analyst1", "L2_ANALYST");
    static final String BASE = "/api/v1/review";

    @BeforeAll
    static void startBus() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(Bus.TOPICS.stream().map(t -> new NewTopic(t, 1, (short) 1)).toList()).all().get();
        }
        bus = new Bus(KAFKA.getBootstrapServers());
    }

    @AfterAll
    static void stopBus() {
        bus.close();
    }

    // ---------------------------------------------------------------- helpers

    record Fx(String caseId, String paymentId, String requestId, ObjectNode event) {
    }

    private Fx newCase(String tier, List<String> floors, long paymentVersion, String dueAt) {
        String caseId = "case_" + Ids.ulid(Instant.now());
        String paymentId = "pay_" + Ids.ulid(Instant.now());
        String requestId = "req_" + Ids.ulid(Instant.now());
        ObjectNode event = bus.reviewRequested(paymentId, requestId, caseId, tier, floors, paymentVersion, dueAt);
        bus.publish("review.requested.v1", paymentId, event);
        await().atMost(Duration.ofSeconds(30)).until(() -> cases.findById(caseId).block() != null);
        return new Fx(caseId, paymentId, requestId, event);
    }

    private Fx newCase() {
        return newCase("L3", List.of("G-03"), 6, null);
    }

    private WebTestClient.RequestHeadersSpec<?> get(String uri, String token) {
        return web.get().uri(uri).header("Authorization", "Bearer " + token);
    }

    private WebTestClient.ResponseSpec post(String uri, String token) {
        return web.post().uri(uri).header("Authorization", "Bearer " + token).exchange();
    }

    private WebTestClient.ResponseSpec decide(String token, String caseId, String key, String ifMatch, String json) {
        WebTestClient.RequestBodySpec spec = web.post().uri(BASE + "/cases/{id}/decisions", caseId)
                .header("Authorization", "Bearer " + token).contentType(MediaType.APPLICATION_JSON);
        if (key != null) {
            spec.header("Idempotency-Key", key);
        }
        if (ifMatch != null) {
            spec.header("If-Match", ifMatch);
        }
        return spec.bodyValue(json).exchange();
    }

    private static final String BLOCK = "{\"decision\":\"BLOCK\",\"reason\":\"Listed party confirmed by the documents\"}";

    private String decisionId(WebTestClient.ResponseSpec accepted) {
        byte[] body = accepted.expectStatus().isAccepted().expectBody().jsonPath("$.status").isEqualTo("PENDING_PUBLICATION")
                .returnResult().getResponseBody();
        return Bus.MAPPER.readTree(body).path("decision_id").asString();
    }

    private ReviewCase caseOf(String caseId) {
        return cases.findById(caseId).block();
    }

    private ReviewDecision decisionById(String id) {
        return decisions.findById(id).block();
    }

    private void awaitCase(String caseId, CaseStatus status) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(caseOf(caseId).status()).isEqualTo(status));
    }

    private void awaitDecision(String id, DecisionStatus status) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(decisionById(id).status()).isEqualTo(status));
    }

    private static List<String> auditActions(String paymentId) {
        return bus.all("audit.events.v1", paymentId).stream().map(s -> s.json().path("payload").path("action").asString()).toList();
    }

    private static void awaitAudit(String paymentId, String action) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(auditActions(paymentId)).contains(action));
    }

    // ---------------------------------------------------------------- case creation

    @Test
    void caseIsCreatedFromSample09AndShownInTheQueueAndAsACasePack() {
        Fx c = newCase("L3", List.of("G-03"), 6, null);
        get(BASE + "/cases?status=OPEN&tier=L3&size=100", ALICE).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.items[?(@.case_id=='" + c.caseId() + "')].priority").isEqualTo("NORMAL")
                .jsonPath("$.items[?(@.case_id=='" + c.caseId() + "')].payment_version").isEqualTo(6)
                .jsonPath("$.total").isNumber();
        get(BASE + "/cases/" + c.caseId(), ALICE).exchange().expectStatus().isOk()
                .expectHeader().valueEquals("ETag", "\"6\"")
                .expectBody()
                .jsonPath("$.case_id").isEqualTo(c.caseId())
                .jsonPath("$.status").isEqualTo("OPEN")
                .jsonPath("$.tier").isEqualTo("L3")
                .jsonPath("$.payment_id").isEqualTo(c.paymentId())
                .jsonPath("$.request_id").isEqualTo(c.requestId())
                .jsonPath("$.amount.currency").isEqualTo("USD")
                .jsonPath("$.parties.creditor").isEqualTo("AL-SAFA FREIGHT FORWARDERS FZE")
                .jsonPath("$.case_pack.cited_clauses[0].clause_id").isEqualTo("SCP-6.2")
                .jsonPath("$.case_pack.cited_clauses[0].text").isNotEmpty()      // the UI never needs another service for the clause text
                .jsonPath("$.case_pack.draft_rfi").isNotEmpty()
                .jsonPath("$.timeline[0].action").isEqualTo("CASE_CREATED")
                .jsonPath("$.overdue").isEqualTo(false)
                .jsonPath("$.due_at").isNotEmpty();
        awaitAudit(c.paymentId(), "CASE_CREATED");
        awaitAudit(c.paymentId(), "CASE_VIEWED");                                 // every view of a case pack is audited
    }

    @Test
    void queueIsSortedHighPriorityFirstThenEarliestDueTime() {
        Fx normalLate = newCase("L3", List.of("G-03"), 1, Instant.now().plus(Duration.ofHours(30)).toString());
        Fx normalEarly = newCase("L3", List.of("G-03"), 1, Instant.now().plus(Duration.ofHours(2)).toString());
        Fx high = newCase("L3", List.of("G-05"), 1, Instant.now().plus(Duration.ofHours(40)).toString());
        byte[] body = get(BASE + "/cases?status=OPEN&size=100", ALICE).exchange().expectStatus().isOk().expectBody().returnResult().getResponseBody();
        List<String> order = new ArrayList<>();
        Bus.MAPPER.readTree(body).path("items").forEach(i -> order.add(i.path("case_id").asString()));
        assertThat(order.indexOf(high.caseId())).isLessThan(order.indexOf(normalEarly.caseId()));
        assertThat(order.indexOf(normalEarly.caseId())).isLessThan(order.indexOf(normalLate.caseId()));
        assertThat(caseOf(high.caseId()).priority()).isEqualTo("HIGH");
    }

    @Test
    void aDuplicateEventIsANoOpAndALaterEventForTheSameCaseOnlyRefreshesThePaymentVersion() {
        Fx c = newCase("L3", List.of("G-03"), 6, null);
        bus.publish("review.requested.v1", c.paymentId(), c.event());                 // the very same event again
        ObjectNode newer = bus.reviewRequested(c.paymentId(), c.requestId(), c.caseId(), "L3", List.of("G-03"), 8, null);
        bus.publish("review.requested.v1", c.paymentId(), newer);                       // a new event for the same case
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(caseOf(c.caseId()).paymentVersion()).isEqualTo(8));
        assertThat(mongo.count(Query.query(Criteria.where("_id").is(c.caseId())), "review_cases").block()).isEqualTo(1);
        assertThat(caseOf(c.caseId()).timeline()).hasSize(1);
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.OPEN);
    }

    @Test
    void poisonMessagesGoToTheDlq() {
        bus.publishRaw("review.requested.v1", "poison", "this is not json");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(bus.onTopic("review.dlq.v1"))
                .anyMatch(d -> "invalid JSON".equals(d.headers().get("dlq-reason"))));
    }

    // ---------------------------------------------------------------- security

    @Test
    void noTokenABadTokenAnExpiredTokenAndAWrongSignatureAreAll401() {
        web.get().uri(BASE + "/cases").exchange().expectStatus().isUnauthorized();
        get(BASE + "/cases", "not-a-jwt").exchange().expectStatus().isUnauthorized();
        get(BASE + "/cases", Tokens.mint("alice", Duration.ofSeconds(-300), Tokens.SECRET, "L3_OFFICER")).exchange().expectStatus().isUnauthorized();
        get(BASE + "/cases", Tokens.mint("alice", Duration.ofHours(1), "another-secret-another-secret-another-1", "L3_OFFICER"))
                .exchange().expectStatus().isUnauthorized();
        web.get().uri(BASE + "/cases?access_token=" + ALICE).exchange().expectStatus().isUnauthorized();   // the query token works on the stream only
    }

    @Test
    void anAnalystHasNoRightsAndEveryRefusalIsAudited() {
        Fx c = newCase();
        get(BASE + "/cases", ANALYST).exchange().expectStatus().isForbidden();
        post(BASE + "/cases/" + c.caseId() + "/claim", ANALYST).expectStatus().isForbidden();
        decide(ANALYST, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isForbidden()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(auditActions("auth")).contains("AUTH_DENIED"));
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.OPEN);       // nothing changed
    }

    @Test
    void aViewerCanLookButNotClaimOrDecide() {
        Fx c = newCase();
        get(BASE + "/cases/" + c.caseId(), VIEWER).exchange().expectStatus().isOk();
        get(BASE + "/cases", VIEWER).exchange().expectStatus().isOk();
        post(BASE + "/cases/" + c.caseId() + "/claim", VIEWER).expectStatus().isForbidden();
        decide(VIEWER, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isForbidden();
    }

    @Test
    void meShowsTheRoles() {
        get(BASE + "/me", ALICE).exchange().expectStatus().isOk().expectBody().jsonPath("$.user_id").isEqualTo("alice")
                .jsonPath("$.roles[0]").isEqualTo("L3_OFFICER");
    }

    @Test
    void devTokenEndpointIssuesAWorkingTokenForASeededReviewer() {
        byte[] body = web.post().uri("/dev/token").contentType(MediaType.APPLICATION_JSON).bodyValue("{\"user_id\":\"alice\"}").exchange()
                .expectStatus().isOk().expectBody().jsonPath("$.token_type").isEqualTo("Bearer").returnResult().getResponseBody();
        String token = Bus.MAPPER.readTree(body).path("access_token").asString();
        get(BASE + "/me", token).exchange().expectStatus().isOk().expectBody().jsonPath("$.user_id").isEqualTo("alice");
        web.post().uri("/dev/token").contentType(MediaType.APPLICATION_JSON).bodyValue("{\"user_id\":\"nobody\"}").exchange().expectStatus().isNotFound();
    }

    // ---------------------------------------------------------------- claim

    @Test
    void claimIsExclusiveAndOwnClaimIsIdempotentAndReleaseGivesTheCaseBack() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("CLAIMED")
                .jsonPath("$.claimed_by").isEqualTo("alice");
        post(BASE + "/cases/" + c.caseId() + "/claim", BOB).expectStatus().isEqualTo(HttpStatus.CONFLICT);
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();                       // again: fine
        post(BASE + "/cases/" + c.caseId() + "/release-claim", BOB).expectStatus().isEqualTo(HttpStatus.CONFLICT);
        post(BASE + "/cases/" + c.caseId() + "/release-claim", ALICE).expectStatus().isOk().expectBody().jsonPath("$.status").isEqualTo("OPEN");
        post(BASE + "/cases/" + c.caseId() + "/claim", BOB).expectStatus().isOk().expectBody().jsonPath("$.claimed_by").isEqualTo("bob");
        post(BASE + "/cases/case_unknown/claim", ALICE).expectStatus().isNotFound();
        get(BASE + "/cases/case_unknown", ALICE).exchange().expectStatus().isNotFound().expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
        awaitAudit(c.paymentId(), "CASE_CLAIMED");
        awaitAudit(c.paymentId(), "CASE_CLAIM_RELEASED");
    }

    @Test
    void filtersFindTheOfficersOwnCases() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        get(BASE + "/cases?assignee=alice&status=CLAIMED&size=100", ALICE).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.items[?(@.case_id=='" + c.caseId() + "')].claimed_by").isEqualTo("alice");
    }

    @Test
    void searchFindsACaseByPaymentIdByPartOfItAndByPartyNameIgnoringCase() {
        Fx c = newCase();
        Fx other = newCase();
        String idPart = c.paymentId().substring(8, 20);                                    // the middle of the payment id
        get(BASE + "/cases?q=" + c.paymentId() + "&size=100", ALICE).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.total").isEqualTo(1).jsonPath("$.items[0].case_id").isEqualTo(c.caseId());
        get(BASE + "/cases?q=" + idPart.toLowerCase() + "&size=100", ALICE).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.items[?(@.case_id=='" + c.caseId() + "')]").isNotEmpty()
                .jsonPath("$.items[?(@.case_id=='" + other.caseId() + "')]").isEmpty();
        web.get().uri(b -> b.path(BASE + "/cases").queryParam("q", "global trading").queryParam("size", 100).build())      // a debtor name from the sample event
                .header("Authorization", "Bearer " + ALICE).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.items[?(@.case_id=='" + c.caseId() + "')]").isNotEmpty();
        get(BASE + "/cases?q=" + c.paymentId() + "&status=CLOSED", ALICE).exchange().expectStatus().isOk().expectBody()   // search + filter together
                .jsonPath("$.total").isEqualTo(0);
    }

    @Test
    void searchTextIsNotARegularExpression() {
        newCase();
        get(BASE + "/cases?q=.*&size=100", ALICE).exchange().expectStatus().isOk().expectBody().jsonPath("$.total").isEqualTo(0);
        get(BASE + "/cases?q=" + "x".repeat(500), ALICE).exchange().expectStatus().isOk();                              // too long is cut, not an error
    }

    // ---------------------------------------------------------------- decisions

    @Test
    void decisionIsAcceptedPublishedAppliedAndTheCaseCloses() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String key = UUID.randomUUID().toString();
        String decisionId = decisionId(decide(ALICE, c.caseId(), key, "\"6\"", BLOCK));
        assertThat(decisionId).startsWith("dec_");

        Seen command = bus.await("review.decision.command.v1", c.paymentId());           // the relay published it
        assertThat(command.key()).isEqualTo(c.paymentId());
        assertThat(command.headers()).containsEntry("x-attempt", "1").containsEntry("x-request-id", c.requestId());
        assertThat(command.json().path("event_type").asString()).isEqualTo("ReviewDecisionSubmitted");
        assertThat(command.json().path("screening_request_id").asString()).isEqualTo(c.requestId());
        assertThat(command.json().path("causation_id").asString()).isEqualTo(c.event().path("event_id").asString());
        var p = command.json().path("payload");
        assertThat(p.path("decision_id").asString()).isEqualTo(decisionId);
        assertThat(p.path("case_id").asString()).isEqualTo(c.caseId());
        assertThat(p.path("decision").asString()).isEqualTo("BLOCK");
        assertThat(p.path("reviewer").path("user_id").asString()).isEqualTo("alice");
        assertThat(p.path("reviewer").path("role").asString()).isEqualTo("L3_OFFICER");
        assertThat(p.path("expected_payment_version").asLong()).isEqualTo(6);
        assertThat(p.path("idempotency_key").asString()).isEqualTo(key);

        awaitDecision(decisionId, DecisionStatus.PENDING_PROCESSING);
        get(BASE + "/cases/" + c.caseId() + "/decisions/" + decisionId, ALICE).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.status").isEqualTo("PENDING_PROCESSING");
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.DECISION_PENDING);

        bus.publish("review.status.v1", c.paymentId(), bus.reviewStatus(command, "APPLIED", null, "BLOCKED", 7));
        awaitDecision(decisionId, DecisionStatus.APPLIED);
        get(BASE + "/cases/" + c.caseId() + "/decisions/" + decisionId, BOB).exchange().expectStatus().isOk().expectBody()
                .jsonPath("$.status").isEqualTo("APPLIED").jsonPath("$.payment_state").isEqualTo("BLOCKED");
        awaitCase(c.caseId(), CaseStatus.CLOSED);
        assertThat(caseOf(c.caseId()).paymentVersion()).isEqualTo(7);
        for (String action : List.of("CASE_CREATED", "CASE_CLAIMED", "DECISION_SUBMITTED", "DECISION_PUBLISHED", "DECISION_APPLIED")) {
            awaitAudit(c.paymentId(), action);
        }
    }

    @Test
    void notAppliedGivesTheCaseBackToTheOfficerWithTheReasonAndTheCurrentVersion() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String decisionId = decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK));
        Seen command = bus.await("review.decision.command.v1", c.paymentId());
        bus.publish("review.status.v1", c.paymentId(), bus.reviewStatus(command, "NOT_APPLIED", "STALE_VERSION", "REVIEW_PENDING_L3", 9));
        awaitDecision(decisionId, DecisionStatus.NOT_APPLIED);
        assertThat(decisionById(decisionId).notAppliedReason()).isEqualTo("STALE_VERSION");
        awaitCase(c.caseId(), CaseStatus.CLAIMED);
        assertThat(caseOf(c.caseId()).claimedBy()).isEqualTo("alice");
        get(BASE + "/cases/" + c.caseId(), ALICE).exchange().expectHeader().valueEquals("ETag", "\"9\"");     // reload shows the new version
        // the officer can retry with the new version
        decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"9\"", BLOCK));
        awaitAudit(c.paymentId(), "DECISION_NOT_APPLIED");
    }

    @Test
    void validationErrorsAre400WithProblemDetails() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String ok = UUID.randomUUID().toString();
        String reason = ",\"reason\":\"a reason that is long enough\"";
        List<WebTestClient.ResponseSpec> bad = List.of(
                decide(ALICE, c.caseId(), null, "\"6\"", BLOCK),                                              // no Idempotency-Key
                decide(ALICE, c.caseId(), "not-a-uuid", "\"6\"", BLOCK),
                decide(ALICE, c.caseId(), ok, null, BLOCK),                                                   // no If-Match
                decide(ALICE, c.caseId(), ok, "\"abc\"", BLOCK),
                decide(ALICE, c.caseId(), ok, "\"6\"", "{\"decision\":\"BLOCK\",\"reason\":\"short\"}"),     // reason under 10 characters
                decide(ALICE, c.caseId(), ok, "\"6\"", "{\"decision\":\"BLOCK\"}"),
                decide(ALICE, c.caseId(), ok, "\"6\"", "{\"decision\":\"REQUEST_INFO\"" + reason + "}"),     // REQUEST_INFO needs rfi_text
                decide(ALICE, c.caseId(), ok, "\"6\"", "{\"decision\":\"DANCE\"" + reason + "}"),
                decide(ALICE, c.caseId(), ok, "\"6\"", "{\"decision\":\"QA_CONFIRM\"" + reason + "}"),        // a QA decision on an L3 case
                decide(ALICE, c.caseId(), ok, "\"6\"", "this is not json"));
        for (WebTestClient.ResponseSpec spec : bad) {
            spec.expectStatus().isBadRequest().expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON)
                    .expectBody().jsonPath("$.detail").isNotEmpty();
        }
        assertThat(mongo.count(Query.query(Criteria.where("case_id").is(c.caseId())), "review_decisions").block()).isZero();
    }

    @Test
    void decisionNeedsAClaimTheRightOwnerAndTheCurrentVersion() {
        Fx c = newCase();
        decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isEqualTo(HttpStatus.CONFLICT)
                .expectBody().jsonPath("$.detail").value(d -> assertThat(d.toString()).contains("claim"));      // not claimed yet
        post(BASE + "/cases/" + c.caseId() + "/claim", BOB).expectStatus().isOk();
        decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isEqualTo(HttpStatus.CONFLICT);   // bob holds it
        post(BASE + "/cases/" + c.caseId() + "/release-claim", BOB).expectStatus().isOk();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"5\"", BLOCK).expectStatus().isEqualTo(HttpStatus.PRECONDITION_FAILED);   // stale
        decide(ALICE, "case_unknown", UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isNotFound();
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.CLAIMED);      // nothing was saved
    }

    @Test
    void theSameIdempotencyKeyGivesTheSameAnswerAndExactlyOneCommand() throws Exception {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String key = UUID.randomUUID().toString();
        String first = decisionId(decide(ALICE, c.caseId(), key, "\"6\"", BLOCK));
        String second = decisionId(decide(ALICE, c.caseId(), key, "\"6\"", BLOCK));       // the case is DECISION_PENDING now, the replay still answers
        assertThat(second).isEqualTo(first);
        decide(ALICE, c.caseId(), key, "\"6\"", "{\"decision\":\"RELEASE\",\"reason\":\"a completely different reason\"}")
                .expectStatus().isEqualTo(HttpStatus.CONFLICT);                                   // same key, other body
        bus.await("review.decision.command.v1", c.paymentId());
        Thread.sleep(1500);
        assertThat(bus.all("review.decision.command.v1", c.paymentId())).hasSize(1);
        assertThat(mongo.count(Query.query(Criteria.where("payment_id").is(c.paymentId()).and("topic").is("review.decision.command.v1")),
                "outbox").block()).isEqualTo(1);
        assertThat(mongo.count(Query.query(Criteria.where("case_id").is(c.caseId())), "review_decisions").block()).isEqualTo(1);
    }

    @Test
    void anOutboxFailureRollsTheWholeDecisionBack() throws Exception {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String key = UUID.randomUUID().toString();
        doReturn(Mono.error(new IllegalStateException("outbox is down"))).when(outbox).enqueue(any(OutboundEvent.class), anyMap());
        try {
            decide(ALICE, c.caseId(), key, "\"6\"", BLOCK).expectStatus().is5xxServerError().expectHeader()
                    .contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON);
        } finally {
            Mockito.reset(outbox);
        }
        assertThat(decisions.findByCaseAndKey(c.caseId(), key).block()).isNull();          // the decision row was rolled back
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.CLAIMED);             // and so was the case change
        Thread.sleep(1500);
        assertThat(bus.all("review.decision.command.v1", c.paymentId())).isEmpty();        // and nothing was published
        decisionId(decide(ALICE, c.caseId(), key, "\"6\"", BLOCK));                         // the same key works afterwards
    }

    @Test
    void theDecisionEndpointIsRateLimitedPerUser() {
        String rateLimited = Tokens.mint("rate-limit-user", "L3_OFFICER");
        Fx c = newCase();                                                   // not claimed by this user: each valid-shaped call is a 409, but it counts
        for (int i = 0; i < 200; i++) {
            decide(rateLimited, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isEqualTo(HttpStatus.CONFLICT);
        }
        decide(rateLimited, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK).expectStatus().isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
    }

    @Test
    void anUnknownDecisionOrOneOfAnotherCaseIs404() {
        Fx c = newCase();
        get(BASE + "/cases/" + c.caseId() + "/decisions/dec_unknown", ALICE).exchange().expectStatus().isNotFound();
        Fx other = newCase();
        post(BASE + "/cases/" + other.caseId() + "/claim", ALICE).expectStatus().isOk();
        String id = decisionId(decide(ALICE, other.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK));
        get(BASE + "/cases/" + c.caseId() + "/decisions/" + id, ALICE).exchange().expectStatus().isNotFound();
    }

    // ---------------------------------------------------------------- RFI

    @Test
    void requestInfoParksTheCaseAndAnRfiReplyReopensItOnce() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String body = "{\"decision\":\"REQUEST_INFO\",\"reason\":\"Goods route unclear; request transport documents.\","
                + "\"rfi_text\":\"Please provide the commercial invoice and bill of lading for container 4021.\"}";
        String decisionId = decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", body));
        Seen command = bus.await("review.decision.command.v1", c.paymentId());
        assertThat(command.json().path("payload").path("rfi_text").asString()).startsWith("Please provide the commercial invoice");
        bus.publish("review.status.v1", c.paymentId(), bus.reviewStatus(command, "APPLIED", null, "RFI_PENDING", 7));
        awaitDecision(decisionId, DecisionStatus.APPLIED);
        awaitCase(c.caseId(), CaseStatus.RFI_WAITING);

        // the RFI window ends: the orchestrator puts the payment back into L3 review and tells everybody
        bus.publish("payment.status.v1", c.paymentId(), bus.paymentStatus(c.paymentId(), c.requestId(), "REVIEW_PENDING_L3", 8));
        awaitCase(c.caseId(), CaseStatus.OPEN);
        ReviewCase reopened = caseOf(c.caseId());
        assertThat(reopened.rfiReply()).isTrue();
        assertThat(reopened.claimedBy()).isNull();
        assertThat(reopened.paymentVersion()).isEqualTo(8);
        assertThat(reopened.timeline()).extracting(t -> t.get("action")).contains("CASE_CREATED", "DECISION_SUBMITTED", "DECISION_APPLIED", "RFI_REPLY_RECEIVED");

        // the second signal (review.requested for the same case) changes nothing more
        bus.publish("review.requested.v1", c.paymentId(), bus.reviewRequested(c.paymentId(), c.requestId(), c.caseId(), "L3", List.of("G-03"), 8, null));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(auditActions(c.paymentId())).contains("RFI_REPLY_RECEIVED"));
        assertThat(caseOf(c.caseId()).timeline().stream().filter(t -> "RFI_REPLY_RECEIVED".equals(t.get("action"))).count()).isEqualTo(1);
        // and the officer can decide again with the new version
        post(BASE + "/cases/" + c.caseId() + "/claim", BOB).expectStatus().isOk();
        decide(BOB, c.caseId(), UUID.randomUUID().toString(), "\"8\"", BLOCK).expectStatus().isAccepted();
    }

    @Test
    void aNewReviewRequestedForAnRfiWaitingCaseReopensItToo() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String body = "{\"decision\":\"REQUEST_INFO\",\"reason\":\"Need documents for the route.\",\"rfi_text\":\"Send the invoice.\"}";
        decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", body));
        Seen command = bus.await("review.decision.command.v1", c.paymentId());
        bus.publish("review.status.v1", c.paymentId(), bus.reviewStatus(command, "APPLIED", null, "RFI_PENDING", 7));
        awaitCase(c.caseId(), CaseStatus.RFI_WAITING);
        bus.publish("review.requested.v1", c.paymentId(), bus.reviewRequested(c.paymentId(), c.requestId(), c.caseId(), "L3", List.of("G-03"), 8, null));
        awaitCase(c.caseId(), CaseStatus.OPEN);
        assertThat(caseOf(c.caseId()).rfiReply()).isTrue();
        assertThat(caseOf(c.caseId()).paymentVersion()).isEqualTo(8);
    }

    // ---------------------------------------------------------------- no answer from the orchestrator

    @Test
    void noAnswerShowsNoResponseKeepsTheCaseLockedAndALateAnswerStillCounts() {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String decisionId = decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK));
        Seen command = bus.await("review.decision.command.v1", c.paymentId());
        awaitDecision(decisionId, DecisionStatus.NO_RESPONSE);                              // timeout is 3 s in this test
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.DECISION_PENDING);
        assertThat(caseOf(c.caseId()).claimedBy()).isEqualTo("alice");
        post(BASE + "/cases/" + c.caseId() + "/claim", BOB).expectStatus().isEqualTo(HttpStatus.CONFLICT);
        awaitAudit(c.paymentId(), "DECISION_NO_RESPONSE");

        bus.publish("review.status.v1", c.paymentId(), bus.reviewStatus(command, "APPLIED", null, "BLOCKED", 7));       // late answer
        awaitDecision(decisionId, DecisionStatus.APPLIED);
        awaitCase(c.caseId(), CaseStatus.CLOSED);
    }

    @Test
    void anAnswerForAnUnknownDecisionIsIgnoredAndTheServiceStaysHealthy() {
        Fx c = newCase();
        ObjectNode ghost = bus.reviewStatus(new Seen("review.decision.command.v1", c.paymentId(), Bus.MAPPER.createObjectNode()
                .put("payment_id", c.paymentId()).put("screening_request_id", c.requestId()).put("event_id", "x")
                .set("payload", Bus.MAPPER.createObjectNode().put("decision_id", "dec_ghost").put("case_id", c.caseId())), Map.of()),
                "APPLIED", null, "RELEASED", 7);
        bus.publish("review.status.v1", c.paymentId(), ghost);
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();       // the consumers and the API are still fine
        assertThat(caseOf(c.caseId()).status()).isEqualTo(CaseStatus.CLAIMED);
        web.get().uri("/actuator/health").exchange().expectStatus().isOk();
    }

    @Test
    void aStalePendingOutboxRowIsRepublishedWithTheStoredEventId() throws Exception {
        Fx c = newCase();
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        String decisionId = decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK));
        Seen first = bus.await("review.decision.command.v1", c.paymentId());
        awaitDecision(decisionId, DecisionStatus.PENDING_PROCESSING);
        // simulate a crash after the send but before the bookkeeping: the same stored event is PENDING again
        Document stored = mongo.findOne(Query.query(Criteria.where("decision_id").is(decisionId)), Document.class, "outbox").block();
        Document copy = new Document(stored);
        copy.put("_id", "obx_manual_" + UUID.randomUUID());
        copy.put("status", "PENDING");
        mongo.insert(copy, "outbox").block();
        List<Seen> both = bus.awaitMany("review.decision.command.v1", c.paymentId(), s -> true, 2);
        assertThat(both.get(1).json().path("event_id").asString()).isEqualTo(first.json().path("event_id").asString());
        assertThat(both.get(1).json().toString()).isEqualTo(first.json().toString());
        assertThat(decisionById(decisionId).status()).isEqualTo(DecisionStatus.PENDING_PROCESSING);   // not moved backwards
    }

    // ---------------------------------------------------------------- QA cases

    @Test
    void qaCasesAreRecordedHereAndNeverSentToTheOrchestrator() throws Exception {
        Fx c = newCase("QA", List.of(), 5, null);
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"5\"", BLOCK).expectStatus().isBadRequest();      // an L3 decision on a QA case
        String decisionId = decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"5\"",
                "{\"decision\":\"QA_CONFIRM\",\"reason\":\"the AI clear was correct\"}"));
        awaitCase(c.caseId(), CaseStatus.CLOSED);
        assertThat(decisionById(decisionId).status()).isEqualTo(DecisionStatus.APPLIED);
        Thread.sleep(1500);
        assertThat(bus.all("review.decision.command.v1", c.paymentId())).isEmpty();
    }

    @Test
    void aiClearedCasesCarryTheAiLevelCanBeFilteredAndAreCountedUntilTheyAreValidated() throws Exception {
        var before = summary();
        Fx c = newCase("QA", List.of(), 5, null);
        assertThat(caseOf(c.caseId()).aiLevel()).isEqualTo("L2");
        assertThat(caseOf(c.caseId()).qaOutcome()).isNull();

        // listed as pending, with its AI level; not listed under the other level or outcome
        assertThat(caseIds("tier=QA&ai_level=L2&qa_outcome=PENDING")).contains(c.caseId());
        assertThat(caseIds("tier=QA&ai_level=L1")).doesNotContain(c.caseId());
        assertThat(caseIds("qa_outcome=CONFIRMED")).doesNotContain(c.caseId());
        var pending = summary();
        assertThat(pending.path("total").path("all").asLong()).isEqualTo(before.path("total").path("all").asLong() + 1);
        assertThat(pending.path("total").path("pending").asLong()).isEqualTo(before.path("total").path("pending").asLong() + 1);
        assertThat(pending.path("by_level").path("L2").path("pending").asLong())
                .isEqualTo(before.path("by_level").path("L2").path("pending").asLong() + 1);

        // validated: the outcome, who and when are recorded; the counts move from pending to confirmed
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"5\"", "{\"decision\":\"QA_CONFIRM\",\"reason\":\"the AI clear was correct\"}")
                .expectStatus().isAccepted();
        awaitCase(c.caseId(), CaseStatus.CLOSED);
        ReviewCase done = caseOf(c.caseId());
        assertThat(done.qaOutcome()).isEqualTo("CONFIRMED");
        assertThat(done.validatedBy()).isNotBlank();
        assertThat(done.validatedAt()).isNotNull();
        assertThat(caseIds("qa_outcome=CONFIRMED")).contains(c.caseId());
        assertThat(caseIds("tier=QA&qa_outcome=PENDING")).doesNotContain(c.caseId());
        var after = summary();
        assertThat(after.path("total").path("all").asLong()).isEqualTo(pending.path("total").path("all").asLong());
        assertThat(after.path("total").path("pending").asLong()).isEqualTo(before.path("total").path("pending").asLong());
        assertThat(after.path("total").path("confirmed").asLong()).isEqualTo(before.path("total").path("confirmed").asLong() + 1);
    }

    @Test
    void aQaEscalationIsRecordedAsEscalatedAndNeverSentToTheOrchestrator() throws Exception {
        Fx c = newCase("QA", List.of(), 5, null);
        post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
        decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"5\"", "{\"decision\":\"QA_ESCALATE\",\"reason\":\"the AI missed the routing bank\"}")
                .expectStatus().isAccepted();
        awaitCase(c.caseId(), CaseStatus.CLOSED);
        assertThat(caseOf(c.caseId()).qaOutcome()).isEqualTo("ESCALATED");
        assertThat(caseIds("qa_outcome=ESCALATED")).contains(c.caseId());
        Thread.sleep(1000);
        assertThat(bus.all("review.decision.command.v1", c.paymentId())).isEmpty();
    }

    @Test
    void theAiClearedSummaryNeedsAViewerRole() {
        web.get().uri(BASE + "/ai-cleared/summary").exchange().expectStatus().isUnauthorized();
        get(BASE + "/ai-cleared/summary", VIEWER).exchange().expectStatus().isOk();
    }

    private tools.jackson.databind.JsonNode summary() {
        byte[] body = get(BASE + "/ai-cleared/summary", VIEWER).exchange().expectStatus().isOk().expectBody().returnResult().getResponseBody();
        return Bus.MAPPER.readTree(body);
    }

    private List<String> caseIds(String query) {
        byte[] body = get(BASE + "/cases?size=100&" + query, VIEWER).exchange().expectStatus().isOk().expectBody().returnResult().getResponseBody();
        List<String> ids = new java.util.ArrayList<>();
        Bus.MAPPER.readTree(body).path("items").forEach(i -> ids.add(i.path("case_id").asString()));
        return ids;
    }

    // ---------------------------------------------------------------- stream (SSE)

    @Test
    void theStreamAnnouncesChangesInOrderAndRefusesOutsiders() {
        web.get().uri(BASE + "/stream").exchange().expectStatus().isUnauthorized();
        web.get().uri(BASE + "/stream").header("Authorization", "Bearer " + ANALYST).accept(MediaType.TEXT_EVENT_STREAM).exchange()
                .expectStatus().isForbidden();

        List<ServerSentEvent<Map<String, Object>>> events = new CopyOnWriteArrayList<>();
        Disposable subscription = web.get().uri(BASE + "/stream?access_token=" + VIEWER).accept(MediaType.TEXT_EVENT_STREAM).exchange()
                .expectStatus().isOk().returnResult(new ParameterizedTypeReference<ServerSentEvent<Map<String, Object>>>() { })
                .getResponseBody().filter(e -> e.event() != null).subscribe(events::add);
        try {
            Fx c = newCase();
            post(BASE + "/cases/" + c.caseId() + "/claim", ALICE).expectStatus().isOk();
            String decisionId = decisionId(decide(ALICE, c.caseId(), UUID.randomUUID().toString(), "\"6\"", BLOCK));
            awaitDecision(decisionId, DecisionStatus.PENDING_PROCESSING);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(sequence(events, c.caseId())).containsSubsequence(
                    "case.created", "case.updated:CLAIMED", "decision.progress:PENDING_PUBLICATION", "case.updated:DECISION_PENDING",
                    "decision.progress:PENDING_PROCESSING"));
            assertThat(events.stream().map(e -> e.data().toString()).toList()).noneMatch(d -> d.contains("case_pack") || d.contains("reason"));
        } finally {
            subscription.dispose();
        }
    }

    private static List<String> sequence(List<ServerSentEvent<Map<String, Object>>> events, String caseId) {
        List<String> out = new ArrayList<>();
        for (ServerSentEvent<Map<String, Object>> e : events) {
            Map<String, Object> d = e.data();
            if (d != null && caseId.equals(d.get("case_id"))) {
                out.add(e.event() + (d.get("status") != null && !e.event().equals("case.created") ? ":" + d.get("status") : ""));
            }
        }
        return out;
    }

    // ---------------------------------------------------------------- the API contract

    @Test
    void openApiDocumentsExactlyTheEndpointsThatExist() throws Exception {
        Set<String> documented = new HashSet<>();
        try (InputStream in = getClass().getResourceAsStream("/static/openapi.yaml")) {
            Map<String, Object> doc = new Yaml().load(in);
            @SuppressWarnings("unchecked")
            Map<String, Map<String, Object>> paths = (Map<String, Map<String, Object>>) doc.get("paths");
            paths.forEach((path, ops) -> ops.keySet().forEach(method -> documented.add(method.toUpperCase() + " " + path.replaceAll("\\{[^}]+}", "{}"))));
        }
        Set<String> implemented = new HashSet<>();
        handlerMapping.getHandlerMethods().forEach((info, method) -> {
            if (info.getPatternsCondition() == null) {
                return;
            }
            info.getPatternsCondition().getPatterns().forEach(pattern -> {
                String path = pattern.getPatternString();
                if (path.startsWith(BASE)) {
                    info.getMethodsCondition().getMethods().forEach(m -> implemented.add(m.name() + " " + path.replaceAll("\\{[^}]+}", "{}")));
                }
            });
        });
        assertThat(implemented).isNotEmpty().isEqualTo(documented);
        web.get().uri("/openapi.yaml").exchange().expectStatus().isOk();                    // served without a token for the React developer
    }

    @Test
    void healthIsUpAndCorsAllowsOnlyTheConfiguredOrigin() {
        web.get().uri("/actuator/health").exchange().expectStatus().isOk();
        web.options().uri(BASE + "/cases").header("Origin", "http://localhost:5173").header("Access-Control-Request-Method", "GET")
                .header("Access-Control-Request-Headers", "authorization,if-match").exchange().expectStatus().isOk()
                .expectHeader().valueEquals("Access-Control-Allow-Origin", "http://localhost:5173");
        web.options().uri(BASE + "/cases").header("Origin", "http://evil.example").header("Access-Control-Request-Method", "GET")
                .exchange().expectStatus().isForbidden();
        get(BASE + "/cases/case_unknown", ALICE).header("Origin", "http://localhost:5173").exchange().expectStatus().isNotFound()
                .expectHeader().valueEquals("Access-Control-Allow-Origin", "http://localhost:5173");       // the error answers carry it too
    }
}

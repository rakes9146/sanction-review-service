package com.poc.sanction.review.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.poc.sanction.review.config.ReviewProperties;
import com.poc.sanction.review.domain.CaseStatus;
import com.poc.sanction.review.web.dto.DecisionRequest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ServiceUnitTest {

    private static ReviewProperties props(int perMinute) {
        return new ReviewProperties(new ReviewProperties.Kafka("x"), new ReviewProperties.Retry(3, 500), 1, 100, false, 24, 60,
                List.of("G-01", "G-02", "G-05"), perMinute, "http://localhost:5173", "secret", false);
    }

    // ---- what happens to a case when the orchestrator answers -------------------------------------------------------------
    @Test
    void appliedDecisionsCloseOrParkOrRequeueTheCase() {
        assertThat(CaseStateMachine.afterAnswer(true, "RELEASED", "alice")).isEqualTo(CaseStatus.CLOSED);
        assertThat(CaseStateMachine.afterAnswer(true, "REJECTED", "alice")).isEqualTo(CaseStatus.CLOSED);
        assertThat(CaseStateMachine.afterAnswer(true, "BLOCKED", "alice")).isEqualTo(CaseStatus.CLOSED);
        assertThat(CaseStateMachine.afterAnswer(true, "RFI_PENDING", "alice")).isEqualTo(CaseStatus.RFI_WAITING);
        assertThat(CaseStateMachine.afterAnswer(true, "REVIEW_PENDING_L3", "alice")).isEqualTo(CaseStatus.OPEN);
    }

    @Test
    void aDecisionThatWasNotAppliedGivesTheCaseBackToTheSameOfficer() {
        assertThat(CaseStateMachine.afterAnswer(false, "REVIEW_PENDING_L3", "alice")).isEqualTo(CaseStatus.CLAIMED);
        assertThat(CaseStateMachine.afterAnswer(false, "REVIEW_PENDING_L3", null)).isEqualTo(CaseStatus.OPEN);
    }

    // ---- priority --------------------------------------------------------------------------------------------------------------
    @Test
    void highPriorityForConfiguredFloorsOrASecurityEvent() {
        List<String> high = List.of("G-01", "G-02", "G-05");
        assertThat(QueuePriority.of(List.of("G-03"), high, false)).isEqualTo(new QueuePriority("NORMAL", 1));
        assertThat(QueuePriority.of(List.of("G-02", "G-03"), high, false)).isEqualTo(new QueuePriority("HIGH", 0));
        assertThat(QueuePriority.of(List.of(), high, true).name()).isEqualTo("HIGH");
        assertThat(QueuePriority.of(List.of(), high, false).rank()).isGreaterThan(QueuePriority.of(List.of("G-01"), high, false).rank());
    }

    // ---- request helpers ---------------------------------------------------------------------------------------------------------
    @Test
    void ifMatchAcceptsQuotedWeakAndPlainVersions() {
        assertThat(DecisionService.parseIfMatch("\"6\"")).isEqualTo(6L);
        assertThat(DecisionService.parseIfMatch("W/\"6\"")).isEqualTo(6L);
        assertThat(DecisionService.parseIfMatch(" 6 ")).isEqualTo(6L);
        assertThat(DecisionService.parseIfMatch("abc")).isNull();
        assertThat(DecisionService.parseIfMatch(null)).isNull();
    }

    @Test
    void theRequestHashIgnoresWhitespaceAroundTextButNotTheContent() {
        String a = DecisionService.hash(new DecisionRequest("BLOCK", " listed party confirmed ", null));
        assertThat(a).isEqualTo(DecisionService.hash(new DecisionRequest("BLOCK", "listed party confirmed", "")));
        assertThat(a).isNotEqualTo(DecisionService.hash(new DecisionRequest("REJECT", "listed party confirmed", null)));
        assertThat(a).isNotEqualTo(DecisionService.hash(new DecisionRequest("BLOCK", "another reason entirely", null)));
        assertThat(DecisionService.hash(new DecisionRequest("REQUEST_INFO", "need documents", "send invoice")))
                .isNotEqualTo(DecisionService.hash(new DecisionRequest("REQUEST_INFO", "need documents", "send contract")));
    }

    // ---- roles -----------------------------------------------------------------------------------------------------------------
    @Test
    void onlyL3OfficersDecideAndViewersCanLook() {
        assertThat(new UserContext("a", Set.of("L3_OFFICER")).isOfficer()).isTrue();
        assertThat(new UserContext("v", Set.of("VIEWER")).isOfficer()).isFalse();
        assertThat(new UserContext("v", Set.of("VIEWER")).canView()).isTrue();
        UserContext analyst = new UserContext("x", Set.of("L2_ANALYST"));        // there is no L2 role: it must not decide, nor even view
        assertThat(analyst.isOfficer()).isFalse();
        assertThat(analyst.canView()).isFalse();
    }

    // ---- rate limit --------------------------------------------------------------------------------------------------------------
    private static final class MovableClock extends Clock {
        long now = 1_000_000;

        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(now); }
    }

    @Test
    void tenDecisionsPerMinutePerUser() {
        MovableClock clock = new MovableClock();
        DecisionRateLimiter limiter = new DecisionRateLimiter(props(10), clock);
        for (int i = 0; i < 10; i++) {
            assertThat(limiter.tryAcquire("alice")).as("call " + i).isTrue();
        }
        assertThat(limiter.tryAcquire("alice")).isFalse();
        assertThat(limiter.tryAcquire("bob")).isTrue();                         // another user has their own allowance
        clock.now += 61_000;
        assertThat(limiter.tryAcquire("alice")).isTrue();                       // a minute later it is free again
    }
}

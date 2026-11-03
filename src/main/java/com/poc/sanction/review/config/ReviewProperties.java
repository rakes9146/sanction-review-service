package com.poc.sanction.review.config;

import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * All tunables. Priority, due time and the other values below are configuration, not policy: the SLA numbers belong to compliance
 * (REVIEW-4). Every value can be overridden by an environment variable (see application.yml).
 *
 * @param autoClaim            false (default): an officer must claim a case before deciding (REVIEW-2)
 * @param defaultDueHours      due time when the event carries none
 * @param statusTimeoutSeconds how long to wait for review.status.v1 before showing NO_RESPONSE
 * @param highPriorityFloors   a case with one of these floors (or a security event) is HIGH priority
 * @param decisionsPerMinute   rate limit of the decision endpoint, per user
 * @param corsAllowedOrigin    the React dev origin
 * @param devAuthEnabled       true only in the dev profile: POST /dev/token issues tokens for the seeded reviewers
 */
@ConfigurationProperties(prefix = "review")
public record ReviewProperties(
        Kafka kafka,
        Retry retry,
        int consumerConcurrency,
        int outboxPollMs,
        boolean autoClaim,
        int defaultDueHours,
        int statusTimeoutSeconds,
        List<String> highPriorityFloors,
        int decisionsPerMinute,
        String corsAllowedOrigin,
        String jwtHs256Secret,
        boolean devAuthEnabled) {

    public record Kafka(String bootstrapServers) {
    }

    /** @param attempts total send attempts, same event_id each time */
    public record Retry(int attempts, long backoffMs) {
    }
}

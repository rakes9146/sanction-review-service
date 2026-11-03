package com.poc.sanction.review.service;

import com.poc.sanction.review.config.ReviewProperties;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

/** Simple in-memory limiter: at most N decisions per user in the last 60 seconds (default 10). One instance only; fine for the POC. */
@Component
public class DecisionRateLimiter {

    private final Map<String, Deque<Long>> calls = new ConcurrentHashMap<>();
    private final ReviewProperties props;
    private final Clock clock;

    public DecisionRateLimiter(ReviewProperties props, Clock clock) {
        this.props = props;
        this.clock = clock;
    }

    /** True if the user may submit now (and counts the call). */
    public boolean tryAcquire(String userId) {
        long now = clock.millis();
        Deque<Long> window = calls.computeIfAbsent(userId, k -> new ArrayDeque<>());
        synchronized (window) {
            while (!window.isEmpty() && now - window.peekFirst() >= 60_000) {
                window.removeFirst();
            }
            if (window.size() >= props.decisionsPerMinute()) {
                return false;
            }
            window.addLast(now);
            return true;
        }
    }
}

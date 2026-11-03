package com.poc.sanction.review.service;

import java.util.List;

/**
 * Queue priority (REVIEW-4): HIGH when a floor from the configured list (default G-01, G-02, G-05) applies or a security event was raised;
 * NORMAL otherwise. The numbers and the list are configuration, not policy. {@code rank} makes HIGH sort before NORMAL.
 */
public record QueuePriority(String name, int rank) {

    public static QueuePriority of(List<String> floors, List<String> highPriorityFloors, boolean securityEvent) {
        boolean high = securityEvent || floors.stream().anyMatch(highPriorityFloors::contains);
        return high ? new QueuePriority("HIGH", 0) : new QueuePriority("NORMAL", 1);
    }
}

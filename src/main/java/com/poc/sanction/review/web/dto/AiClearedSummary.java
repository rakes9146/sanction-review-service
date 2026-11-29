package com.poc.sanction.review.web.dto;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;

/**
 * Monitoring numbers for payments the AI released (QA cases). {@code pending} = waiting for a human, {@code confirmed} = the AI clear was
 * right, {@code escalated} = the officer says the AI was wrong. {@code byLevel} splits the same numbers by the AI level that cleared (L1, L2).
 */
public record AiClearedSummary(Counts total, Map<String, Counts> byLevel) {

    public record Counts(long all, long pending, long confirmed, long escalated) {
        static Counts add(Counts a, String outcome, long n) {
            return switch (outcome) {
                case "CONFIRMED" -> new Counts(a.all + n, a.pending, a.confirmed + n, a.escalated);
                case "ESCALATED" -> new Counts(a.all + n, a.pending, a.confirmed, a.escalated + n);
                default -> new Counts(a.all + n, a.pending + n, a.confirmed, a.escalated);
            };
        }
    }

    /** @param rows the grouped counts: {_id: {ai_level, qa_outcome}, n} (level and outcome may be null) */
    public static AiClearedSummary of(List<Document> rows) {
        Counts none = new Counts(0, 0, 0, 0);
        Counts total = none;
        Map<String, Counts> levels = new LinkedHashMap<>();
        levels.put("L1", none);
        levels.put("L2", none);
        for (Document row : rows) {
            Document id = row.get("_id", Document.class);
            String level = id == null || id.getString("ai_level") == null ? "UNKNOWN" : id.getString("ai_level");
            String outcome = id == null || id.getString("qa_outcome") == null ? "PENDING" : id.getString("qa_outcome");
            long n = ((Number) row.get("n")).longValue();
            total = Counts.add(total, outcome, n);
            levels.put(level, Counts.add(levels.getOrDefault(level, none), outcome, n));
        }
        return new AiClearedSummary(total, levels);
    }
}

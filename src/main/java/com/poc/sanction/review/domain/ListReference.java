package com.poc.sanction.review.domain;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** How a listed party is named to people: its list and the publisher's number ("OFAC 2674", "UN QDi.001"). */
public final class ListReference {

    public static final String SOURCE = "list_source";
    public static final String NUMBER = "list_reference";
    private static final String SEPARATOR = " ";

    private ListReference() {
    }

    /** Empty for a hit that is not on a listed party (country, word list, bank code). */
    public static Optional<String> of(Map<String, Object> hit) {
        Object source = hit.get(SOURCE);
        Object number = hit.get(NUMBER);
        return source == null || number == null ? Optional.empty() : Optional.of(source + SEPARATOR + number);
    }

    /** The distinct references of a case's hits, in hit order. */
    public static List<String> of(List<Map<String, Object>> hits) {
        return hits == null ? List.of() : hits.stream().filter(Objects::nonNull).map(ListReference::of)
                .flatMap(Optional::stream).distinct().toList();
    }
}

package com.poc.sanction.review;

import static org.assertj.core.api.Assertions.assertThat;

import com.poc.sanction.review.domain.ListReference;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ListReferenceTest {

    @Test
    void namesEachListedPartyOnceAndSkipsHitsThatAreNotOnAList() {
        assertThat(ListReference.of(List.of(
                Map.<String, Object>of("list_source", "OFAC", "list_reference", "2674"),
                Map.<String, Object>of("rule_id", "S1-R03"),
                Map.<String, Object>of("list_source", "UN", "list_reference", "QDi.001"),
                Map.<String, Object>of("list_source", "OFAC", "list_reference", "2674"))))
                .containsExactly("OFAC 2674", "UN QDi.001");
        assertThat(ListReference.of((List<Map<String, Object>>) null)).isEmpty();
    }
}

package com.poc.sanction.review.web.dto;

import java.util.List;
import java.util.Map;

/** A page of payments plus how many payments there are in each category (the numbers on the tabs; {@code ALL} is the total). */
public record PaymentPage(List<PaymentRow> items, int page, int size, long total, Map<String, Long> counts) {
}

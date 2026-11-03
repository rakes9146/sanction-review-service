package com.poc.sanction.review.web.dto;

import java.util.List;

/** Who the caller is, for the UI (which buttons to show). */
public record MeResponse(String userId, List<String> roles) {
}

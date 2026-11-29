package com.poc.sanction.review.web;

import com.poc.sanction.review.service.CaseService;
import com.poc.sanction.review.web.dto.AiClearedSummary;
import com.poc.sanction.review.web.dto.CaseDetail;
import com.poc.sanction.review.web.dto.CaseSummary;
import com.poc.sanction.review.web.dto.MeResponse;
import com.poc.sanction.review.web.dto.PageResponse;
import java.time.Clock;
import java.util.ArrayList;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/** The queue, the case pack, claim / release, and /me. The only REST in the platform besides read-only ops endpoints (React UI to Review Service). */
@RestController
@RequestMapping("/api/v1/review")
public class CaseController {

    private final CaseService cases;
    private final Clock clock;

    public CaseController(CaseService cases, Clock clock) {
        this.cases = cases;
        this.clock = clock;
    }

    /** Queue: HIGH priority first, then the earliest due time. */
    @GetMapping("/cases")
    public Mono<PageResponse<CaseSummary>> list(@AuthenticationPrincipal Jwt jwt, @RequestParam(required = false) String status,
                                                @RequestParam(required = false) String tier, @RequestParam(required = false) String assignee,
                                                @RequestParam(required = false) String q,
                                                @RequestParam(name = "ai_level", required = false) String aiLevel,
                                                @RequestParam(name = "qa_outcome", required = false) String qaOutcome,
                                                @RequestParam(defaultValue = "0") int page, @RequestParam(defaultValue = "20") int size) {
        return cases.list(Users.from(jwt), status, tier, assignee, q, aiLevel, qaOutcome, page, size);
    }

    /** Payments released by the AI (QA cases): how many, by AI level, and how many still wait for a human to validate them. */
    @GetMapping("/ai-cleared/summary")
    public Mono<AiClearedSummary> aiClearedSummary(@AuthenticationPrincipal Jwt jwt) {
        return cases.aiClearedSummary(Users.from(jwt));
    }

    /** The full case pack. The ETag header is the payment version: send it back as If-Match when you decide. */
    @GetMapping("/cases/{caseId}")
    public Mono<ResponseEntity<CaseDetail>> detail(@AuthenticationPrincipal Jwt jwt, @PathVariable String caseId) {
        return cases.view(Users.from(jwt), caseId).map(c -> ResponseEntity.ok().eTag("\"" + c.paymentVersion() + "\"")
                .body(CaseDetail.of(c, clock.instant())));
    }

    @PostMapping("/cases/{caseId}/claim")
    public Mono<ResponseEntity<CaseDetail>> claim(@AuthenticationPrincipal Jwt jwt, @PathVariable String caseId) {
        return cases.claim(Users.from(jwt), caseId).map(c -> ResponseEntity.ok().eTag("\"" + c.paymentVersion() + "\"")
                .body(CaseDetail.of(c, clock.instant())));
    }

    @PostMapping("/cases/{caseId}/release-claim")
    public Mono<ResponseEntity<CaseDetail>> release(@AuthenticationPrincipal Jwt jwt, @PathVariable String caseId) {
        return cases.release(Users.from(jwt), caseId).map(c -> ResponseEntity.ok().eTag("\"" + c.paymentVersion() + "\"")
                .body(CaseDetail.of(c, clock.instant())));
    }

    @GetMapping("/me")
    public Mono<MeResponse> me(@AuthenticationPrincipal Jwt jwt) {
        var user = Users.from(jwt);
        return Mono.just(new MeResponse(user.userId(), new ArrayList<>(user.roles()).stream().sorted().toList()));
    }
}

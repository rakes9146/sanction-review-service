package com.poc.sanction.review.web;

import com.poc.sanction.review.service.DecisionService;
import com.poc.sanction.review.web.dto.DecisionAccepted;
import com.poc.sanction.review.web.dto.DecisionRequest;
import com.poc.sanction.review.web.dto.DecisionView;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/** Submit a decision (202) and follow its progress. */
@RestController
@RequestMapping("/api/v1/review/cases/{caseId}/decisions")
public class DecisionController {

    private final DecisionService decisions;

    public DecisionController(DecisionService decisions) {
        this.decisions = decisions;
    }

    /**
     * Headers Idempotency-Key (UUID) and If-Match (the ETag of the case you looked at) are both required. 202 means "saved and queued for the
     * orchestrator", NOT "applied": poll GET .../decisions/{id} or listen on the stream.
     */
    @PostMapping
    public Mono<ResponseEntity<DecisionAccepted>> submit(@AuthenticationPrincipal Jwt jwt, @PathVariable String caseId,
                                                         @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey,
                                                         @RequestHeader(name = "If-Match", required = false) String ifMatch,
                                                         @RequestBody(required = false) DecisionRequest body) {
        return decisions.submit(Users.from(jwt), caseId, idempotencyKey, ifMatch, body)
                .map(accepted -> ResponseEntity.status(HttpStatus.ACCEPTED).body(accepted));
    }

    @GetMapping("/{decisionId}")
    public Mono<DecisionView> progress(@AuthenticationPrincipal Jwt jwt, @PathVariable String caseId, @PathVariable String decisionId) {
        return decisions.progress(Users.from(jwt), caseId, decisionId);
    }
}

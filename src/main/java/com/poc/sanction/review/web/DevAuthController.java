package com.poc.sanction.review.web;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.poc.sanction.review.config.ReviewProperties;
import com.poc.sanction.review.repository.ReviewerRepository;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;

/**
 * DEV ONLY: POST /dev/token {"user_id": "alice"} issues a token for a seeded reviewer, so the React developer can work before the real identity
 * provider exists. Answers 404 unless review.dev-auth-enabled=true (profile dev). Never enable it outside a developer machine.
 */
@RestController
public class DevAuthController {

    private static final Duration LIFETIME = Duration.ofHours(8);

    private final ReviewProperties props;
    private final ReviewerRepository reviewers;
    private final Clock clock;

    public DevAuthController(ReviewProperties props, ReviewerRepository reviewers, Clock clock) {
        this.props = props;
        this.reviewers = reviewers;
        this.clock = clock;
    }

    public record TokenRequest(String userId) {
    }

    @PostMapping("/dev/token")
    public Mono<Map<String, Object>> token(@RequestBody TokenRequest request) {
        if (!props.devAuthEnabled()) {
            return Mono.error(new ResponseStatusException(HttpStatus.NOT_FOUND));
        }
        return reviewers.findByUserId(request.userId() == null ? "" : request.userId())
                .switchIfEmpty(Mono.error(ApiException.notFound("no seeded reviewer " + request.userId())))
                .map(doc -> {
                    @SuppressWarnings("unchecked")
                    List<String> roles = (List<String>) doc.get("roles");
                    Date issued = Date.from(clock.instant());
                    JWTClaimsSet claims = new JWTClaimsSet.Builder().subject(doc.getString("_id")).issuer("review-dev")
                            .claim("roles", roles).claim("name", doc.getString("display_name")).issueTime(issued)
                            .expirationTime(Date.from(clock.instant().plus(LIFETIME))).build();
                    try {
                        SignedJWT jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
                        jwt.sign(new MACSigner(props.jwtHs256Secret().getBytes(StandardCharsets.UTF_8)));
                        Map<String, Object> out = new LinkedHashMap<>();
                        out.put("access_token", jwt.serialize());
                        out.put("token_type", "Bearer");
                        out.put("expires_in", LIFETIME.toSeconds());
                        out.put("roles", roles);
                        return out;
                    } catch (com.nimbusds.jose.JOSEException e) {
                        throw new IllegalStateException("cannot sign the dev token", e);
                    }
                });
    }
}

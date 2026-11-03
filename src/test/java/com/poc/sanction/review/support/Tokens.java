package com.poc.sanction.review.support;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;

/** Mints real HS256 tokens for tests, with the same secret the service is configured with. */
public final class Tokens {

    public static final String SECRET = "test-secret-test-secret-test-secret-123";

    private Tokens() {
    }

    public static String mint(String userId, String... roles) {
        return mint(userId, Duration.ofHours(1), SECRET, roles);
    }

    public static String mint(String userId, Duration lifetime, String secret, String... roles) {
        try {
            Instant now = Instant.now();
            JWTClaimsSet claims = new JWTClaimsSet.Builder().subject(userId).claim("roles", List.of(roles))
                    .issueTime(Date.from(now.minusSeconds(120))).expirationTime(Date.from(now.plus(lifetime))).build();
            SignedJWT jwt = new SignedJWT(new JWSHeader(JWSAlgorithm.HS256), claims);
            jwt.sign(new MACSigner(secret.getBytes(StandardCharsets.UTF_8)));
            return jwt.serialize();
        } catch (JOSEException e) {
            throw new IllegalStateException(e);
        }
    }
}

package com.poc.sanction.review.web;

import com.poc.sanction.review.service.UserContext;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.springframework.security.oauth2.jwt.Jwt;

/** Builds the caller from the JWT: sub = user id, claim roles = list of roles. */
final class Users {

    private Users() {
    }

    static UserContext from(Jwt jwt) {
        List<String> roles = jwt.getClaimAsStringList("roles");
        Set<String> set = roles == null ? Set.of() : new HashSet<>(roles);
        return new UserContext(jwt.getSubject(), set);
    }
}

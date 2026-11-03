package com.poc.sanction.review.service;

import com.poc.sanction.review.domain.Roles;
import java.util.Set;

/**
 * Who is calling, taken from the JWT (sub = user id, roles claim). Role checks are made in the service layer with this object, not only
 * in the filter chain, so a new endpoint cannot forget them.
 */
public record UserContext(String userId, Set<String> roles) {

    public boolean isOfficer() {
        return roles.contains(Roles.L3_OFFICER);
    }

    /** May read the queue and case packs. */
    public boolean canView() {
        return isOfficer() || roles.contains(Roles.VIEWER);
    }
}

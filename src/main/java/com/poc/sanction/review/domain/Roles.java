package com.poc.sanction.review.domain;

/** The roles in the JWT roles claim. L1 and L2 are AI passes, so L3_OFFICER is the only role that may decide. */
public final class Roles {

    public static final String L3_OFFICER = "L3_OFFICER";
    public static final String VIEWER = "VIEWER";

    private Roles() {
    }
}

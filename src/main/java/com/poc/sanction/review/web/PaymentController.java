package com.poc.sanction.review.web;

import com.poc.sanction.review.service.PaymentService;
import com.poc.sanction.review.web.dto.PaymentPage;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/** All payments, filtered by where they stand. */
@RestController
@RequestMapping("/api/v1/review")
public class PaymentController {

    private final PaymentService payments;

    public PaymentController(PaymentService payments) {
        this.payments = payments;
    }

    @GetMapping("/payments")
    public Mono<PaymentPage> list(@AuthenticationPrincipal Jwt jwt, @RequestParam(required = false) String category,
                                  @RequestParam(required = false) String q, @RequestParam(defaultValue = "0") int page,
                                  @RequestParam(defaultValue = "20") int size) {
        return payments.list(Users.from(jwt), category, q, page, size);
    }
}

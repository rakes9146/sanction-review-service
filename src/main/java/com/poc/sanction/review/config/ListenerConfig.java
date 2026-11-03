package com.poc.sanction.review.config;

import com.poc.sanction.review.messaging.DlqPublisher;
import com.poc.sanction.review.messaging.PaymentStatusHandler;
import com.poc.sanction.review.messaging.ReactiveKafkaListener;
import com.poc.sanction.review.messaging.ReviewRequestedHandler;
import com.poc.sanction.review.messaging.ReviewStatusHandler;
import com.poc.sanction.review.messaging.Topics;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

/** The three consumers: one topic + one group + one handler each (shared-contracts section 5). */
@Configuration
public class ListenerConfig {

    @Bean
    ReactiveKafkaListener reviewRequestedListener(ReviewRequestedHandler handler, ReviewProperties props, ObjectMapper mapper, DlqPublisher dlq) {
        return new ReactiveKafkaListener("review-requested", Topics.REVIEW_REQUESTED, Topics.GROUP_REQUESTED, handler, props, mapper, dlq, true);
    }

    @Bean
    ReactiveKafkaListener reviewStatusListener(ReviewStatusHandler handler, ReviewProperties props, ObjectMapper mapper, DlqPublisher dlq) {
        return new ReactiveKafkaListener("review-status", Topics.REVIEW_STATUS, Topics.GROUP_STATUS, handler, props, mapper, dlq, true);
    }

    @Bean
    ReactiveKafkaListener paymentStatusListener(PaymentStatusHandler handler, ReviewProperties props, ObjectMapper mapper, DlqPublisher dlq) {
        return new ReactiveKafkaListener("payment-status", Topics.PAYMENT_STATUS, Topics.GROUP_PAYMENT_STATUS, handler, props, mapper, dlq, true);
    }
}

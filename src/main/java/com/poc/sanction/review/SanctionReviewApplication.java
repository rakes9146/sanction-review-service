package com.poc.sanction.review;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class SanctionReviewApplication {
    public static void main(String[] args) {
        SpringApplication.run(SanctionReviewApplication.class, args);
    }
}

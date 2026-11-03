package com.poc.sanction.review.repository;

import org.bson.Document;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Mono;

/** Collection {@code reviewers}: the POC user list, used ONLY by the dev profile to issue tokens. A real identity provider replaces it. */
@Repository
public class ReviewerRepository {

    private final ReactiveMongoTemplate mongo;

    public ReviewerRepository(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    public Mono<Document> findByUserId(String userId) {
        return mongo.findOne(Query.query(Criteria.where("_id").is(userId)), Document.class, "reviewers");
    }
}

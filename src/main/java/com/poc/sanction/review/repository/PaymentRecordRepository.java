package com.poc.sanction.review.repository;

import com.poc.sanction.review.domain.PaymentRecord;
import java.util.ArrayList;
import java.util.List;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Collection {@code payment_records}: one document per payment. */
@Repository
public class PaymentRecordRepository {

    private final ReactiveMongoTemplate mongo;

    public PaymentRecordRepository(ReactiveMongoTemplate mongo) {
        this.mongo = mongo;
    }

    public Mono<PaymentRecord> findById(String paymentId) {
        return mongo.findById(paymentId, PaymentRecord.class);
    }

    public Mono<PaymentRecord> save(PaymentRecord record) {
        return mongo.save(record);
    }

    private static Query query(String category, String search, List<String> alsoPayments) {
        List<Criteria> parts = new ArrayList<>();
        if (category != null && !category.isBlank()) {
            parts.add(Criteria.where("category").is(category));
        }
        if (search != null && !search.isBlank()) {
            String text = search.trim();
            String pattern = java.util.regex.Pattern.quote(text.length() > 100 ? text.substring(0, 100) : text);
            parts.add(new Criteria().orOperator(Criteria.where("_id").in(alsoPayments), Criteria.where("_id").regex(pattern, "i"), Criteria.where("txn_ref").regex(pattern, "i"),
                    Criteria.where("parties.debtor").regex(pattern, "i"), Criteria.where("parties.creditor").regex(pattern, "i")));
        }
        return parts.isEmpty() ? new Query() : new Query(new Criteria().andOperator(parts));
    }

    /** Newest first; the L3 waiting list is oldest first, so the longest waiting payment is on top. */
    public Flux<PaymentRecord> list(String category, String search, List<String> alsoPayments, boolean oldestFirst, int page,
                                    int size) {
        Sort sort = Sort.by(oldestFirst ? Sort.Direction.ASC : Sort.Direction.DESC, "updated_at", "_id");
        return mongo.find(query(category, search, alsoPayments).with(sort).skip((long) page * size).limit(size), PaymentRecord.class);
    }

    public Mono<Long> count(String category, String search, List<String> alsoPayments) {
        return mongo.count(query(category, search, alsoPayments), PaymentRecord.class);
    }

    /** [{_id: category, n}] over all payments. */
    public Flux<org.bson.Document> countByCategory() {
        return mongo.aggregate(Aggregation.newAggregation(Aggregation.group("category").count().as("n")), "payment_records",
                org.bson.Document.class);
    }
}

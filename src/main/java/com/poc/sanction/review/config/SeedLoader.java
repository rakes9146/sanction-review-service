package com.poc.sanction.review.config;

import java.io.InputStream;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

/**
 * Start-up job, before the consumers start: indexes for the outbox and (once) the POC reviewer list used by the dev token endpoint.
 * The case and decision indexes come from the annotations on the documents. Infrastructure code: it may wait for the database once.
 */
@Component
public class SeedLoader implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(SeedLoader.class);

    private final ReactiveMongoTemplate mongo;
    private final ObjectMapper mapper;
    private boolean running;

    public SeedLoader(ReactiveMongoTemplate mongo, ObjectMapper mapper) {
        this.mongo = mongo;
        this.mapper = mapper;
    }

    @Override
    public int getPhase() {
        return Integer.MIN_VALUE + 100;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void start() {
        mongo.indexOps("outbox").createIndex(new Index().on("status", Sort.Direction.ASC).on("created_at", Sort.Direction.ASC))
                .block(Duration.ofSeconds(30));
        mongo.indexOps("outbox").createIndex(new Index().on("event_id", Sort.Direction.ASC)).block(Duration.ofSeconds(30));
        Long existing = mongo.count(new Query(), "reviewers").block(Duration.ofSeconds(30));
        if (existing == null || existing == 0) {
            try (InputStream in = new ClassPathResource("seed/reviewers.json").getInputStream()) {
                List<Map<String, Object>> rows = mapper.readValue(in, List.class);
                mongo.insert(rows.stream().map(Document::new).toList(), "reviewers").collectList().block(Duration.ofSeconds(30));
                log.info("seeded reviewers with {} rows", rows.size());
            } catch (java.io.IOException e) {
                throw new IllegalStateException("cannot read seed/reviewers.json", e);
            }
        }
        running = true;
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}

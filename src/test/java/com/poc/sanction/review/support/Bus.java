package com.poc.sanction.review.support;

import org.awaitility.Awaitility;

import com.poc.sanction.review.util.Ids;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Test stand-in for the other services: records every event the orchestrator publishes and publishes the events the
 * other services would send (screening result, AI result, review decision, inbound payments).
 */
public class Bus implements AutoCloseable {

    public static final List<String> TOPICS = List.of("review.requested.v1", "review.decision.command.v1", "review.status.v1",
            "payment.status.v1", "audit.events.v1", "review.dlq.v1");

    public record Seen(String topic, String key, JsonNode json, Map<String, String> headers) {
    }

    public static final JsonMapper MAPPER = JsonMapper.builder().build();

    private final String bootstrap;
    private final List<Seen> seen = new CopyOnWriteArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final KafkaProducer<String, String> producer;
    private final Thread poller;

    public Bus(String bootstrap) {
        this.bootstrap = bootstrap;
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.producer = new KafkaProducer<>(p);
        this.poller = new Thread(this::poll, "test-bus");
        this.poller.setDaemon(true);
        this.poller.start();
    }

    private void poll() {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-bus-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        try (KafkaConsumer<String, String> c = new KafkaConsumer<>(p)) {
            c.subscribe(TOPICS);
            while (running.get()) {
                c.poll(Duration.ofMillis(200)).forEach(r -> {
                    try {
                        Map<String, String> headers = new java.util.HashMap<>();
                        r.headers().forEach(h -> headers.put(h.key(), new String(h.value())));
                        seen.add(new Seen(r.topic(), r.key(), MAPPER.readTree(r.value()), headers));
                    } catch (RuntimeException e) {
                        Map<String, String> headers = new java.util.HashMap<>();
                        r.headers().forEach(h -> headers.put(h.key(), new String(h.value())));
                        seen.add(new Seen(r.topic(), r.key(), MAPPER.createObjectNode().put("raw", r.value()),
                                headers));
                    }
                });
            }
        }
    }

    public List<Seen> all(String topic, String paymentId) {
        return seen.stream().filter(s -> s.topic().equals(topic)
                && paymentId.equals(s.json().path("payment_id").asString(null))).toList();
    }

    public List<Seen> onTopic(String topic) {
        return seen.stream().filter(s -> s.topic().equals(topic)).toList();
    }

    public Seen await(String topic, String paymentId, Predicate<Seen> match) {
        return awaitMany(topic, paymentId, match, 1).getFirst();
    }

    public List<Seen> awaitMany(String topic, String paymentId, Predicate<Seen> match, int count) {
        Awaitility.await().atMost(Duration.ofSeconds(40)).pollInterval(Duration.ofMillis(100))
                .until(() -> all(topic, paymentId).stream().filter(match).count() >= count);
        return all(topic, paymentId).stream().filter(match).toList();
    }

    public Seen await(String topic, String paymentId) {
        return await(topic, paymentId, s -> true);
    }

    public void publish(String topic, String key, JsonNode json) {
        producer.send(new ProducerRecord<>(topic, key, json.toString()));
        producer.flush();
    }

    public void publishRaw(String topic, String key, String raw) {
        producer.send(new ProducerRecord<>(topic, key, raw));
        producer.flush();
    }

    // ---- builders for the events other services would send ----

    public static ObjectNode envelope(String eventType, String producerName, String paymentId, String requestId,
                                      String causationId, ObjectNode payload) {
        ObjectNode e = MAPPER.createObjectNode();
        e.put("event_id", Ids.uuidV7(Instant.now()));
        e.put("event_type", eventType);
        e.put("event_version", 1);
        e.put("correlation_id", paymentId);
        e.put("causation_id", causationId);
        e.put("payment_id", paymentId);
        e.put("screening_request_id", requestId);
        e.put("producer", producerName);
        e.put("timestamp", Ids.timestamp(Instant.now()));
        e.put("schema_version", "1.0.0");
        e.putObject("trace_context").put("traceparent", "00-394bc4ee3c7ab02d14bc67fd0d2b0973-14f294afe8031ca1-01");
        e.set("payload", payload);
        return e;
    }

    // ---- events the orchestrator would send --------------------------------------------------------------------------

    /** review.requested.v1 in the shape of sample 09. */
    public ObjectNode reviewRequested(String paymentId, String requestId, String caseId, String tier, List<String> floors, long paymentVersion,
                                      String dueAt) {
        ObjectNode p = MAPPER.createObjectNode();
        p.put("case_id", caseId);
        p.put("tier", tier);
        if ("QA".equals(tier)) {
            p.put("ai_level", "L2");                      // a QA case is a payment the AI released; this one was cleared at level L2
        }
        p.put("priority", "NORMAL");
        p.put("payment_version", paymentVersion);
        p.put("source_system", "MOCK");
        p.put("txn_ref", "MT" + caseId.substring(5, 17));
        p.put("format", "MT103");
        p.putObject("amount").put("value", "18450.00").put("currency", "USD");
        p.putObject("parties").put("debtor", "GLOBAL TRADING CORP").put("creditor", "AL-SAFA FREIGHT FORWARDERS FZE");
        p.putArray("reasons").addObject().put("code", "G-03").put("text", "Location word TEHRAN found in Field 70 (S2-R04)");
        var f = p.putArray("floors");
        floors.forEach(f::add);
        p.put("screening_outcome", "POTENTIAL_MATCH");
        p.put("alert_score", 0.3);
        p.put("ai_summary_ref", "ai.review.result event x");
        ObjectNode pack = p.putObject("case_pack");
        pack.put("summary", "Tehran Street in Dubai appears as a routing hub in Field 70.");
        pack.put("recommendation", "RECOMMEND_RFI");
        pack.putArray("cited_clauses").addObject().put("clause_id", "SCP-6.2").put("text", "(synthetic) A place word that is part of a street name is not by itself a sanctioned location.");
        pack.put("draft_rfi", "Please provide the commercial invoice and bill of lading for container 4021.");
        pack.putNull("draft_notice");
        p.putArray("hits").addObject().put("rule_id", "S2-R04").put("field_path", "70").put("matched_text", "TEHRAN");
        if (dueAt != null) {
            p.put("due_at", dueAt);
        }
        return envelope("ReviewRequested", "sanction-orchestrator@1.0.0", paymentId, requestId, "01a14afe-c002-79e1-8ebc-bbbbbbbb0001", p);
    }

    /** review.status.v1 (sample 11). */
    public ObjectNode reviewStatus(Seen command, String result, String reasonNotApplied, String paymentState, long paymentVersion) {
        ObjectNode p = MAPPER.createObjectNode();
        p.put("decision_id", command.json().path("payload").path("decision_id").asString());
        p.put("case_id", command.json().path("payload").path("case_id").asString());
        p.put("result", result);
        if (reasonNotApplied == null) {
            p.putNull("reason_not_applied");
        } else {
            p.put("reason_not_applied", reasonNotApplied);
        }
        p.put("payment_state", paymentState);
        p.put("payment_version", paymentVersion);
        return envelope("ReviewDecisionProcessed", "sanction-orchestrator@1.0.0", command.json().path("payment_id").asString(),
                command.json().path("screening_request_id").asString(), command.json().path("event_id").asString(), p);
    }

    /** payment.status.v1 (sample 12), reduced to the fields this service reads. */
    public ObjectNode paymentStatus(String paymentId, String requestId, String state, long paymentVersion) {
        ObjectNode p = MAPPER.createObjectNode();
        p.put("state", state);
        p.put("payment_version", paymentVersion);
        return envelope("PaymentStatusChanged", "sanction-orchestrator@1.0.0", paymentId, requestId, null, p);
    }

    /** payment.status.v1 with everything the payment list shows. */
    public ObjectNode paymentStatus(String paymentId, String state, long version, String aiLevel, String reviewTier) {
        ObjectNode p = MAPPER.createObjectNode();
        p.put("txn_ref", "TX" + paymentId.substring(paymentId.length() - 12));
        p.put("state", state);
        p.put("ai_level", aiLevel);
        p.put("review_tier", reviewTier);
        p.put("payment_version", version);
        p.put("format", "NEFT");
        p.putObject("amount").put("value", "100.00").put("currency", "INR");
        p.putObject("parties").put("debtor", "PAYER " + paymentId).put("creditor", "PAYEE");
        return envelope("PaymentStatusChanged", "sanction-orchestrator@1.0.0", paymentId, "req_" + paymentId, null, p);
    }

    @Override
    public void close() {
        running.set(false);
        producer.close(Duration.ofSeconds(2));
    }
}

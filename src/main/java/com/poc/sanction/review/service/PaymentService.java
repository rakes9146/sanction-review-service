package com.poc.sanction.review.service;

import com.poc.sanction.review.domain.PaymentCategory;
import com.poc.sanction.review.domain.PaymentRecord;
import com.poc.sanction.review.domain.ReviewCase;
import com.poc.sanction.review.messaging.Env;
import com.poc.sanction.review.repository.PaymentRecordRepository;
import com.poc.sanction.review.repository.ReviewCaseRepository;
import com.poc.sanction.review.web.dto.PaymentPage;
import com.poc.sanction.review.web.dto.PaymentRow;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/** Every payment and where it stands: kept up to date from payment.status.v1 and listed for the UI. */
@Service
public class PaymentService {

    private final PaymentRecordRepository payments;
    private final ReviewCaseRepository cases;
    private final CaseService caseService;
    private final ObjectMapper mapper;
    private final Clock clock;

    public PaymentService(PaymentRecordRepository payments, ReviewCaseRepository cases, CaseService caseService, ObjectMapper mapper,
                          Clock clock) {
        this.payments = payments;
        this.cases = cases;
        this.caseService = caseService;
        this.mapper = mapper;
        this.clock = clock;
    }

    /** Stores the status, unless a newer one is already stored (events can be repeated or late). */
    public Mono<Void> record(Env env) {
        JsonNode p = env.payload();
        String id = env.paymentId();
        long version = p.path("payment_version").asLong(0);
        String state = p.path("state").asString("");
        String aiLevel = p.path("ai_level").asString(null);
        PaymentCategory category = PaymentCategory.of(state, aiLevel, p.path("review_tier").asString(null));
        PaymentRecord latest = new PaymentRecord(id, p.path("txn_ref").asString(null), p.path("format").asString(null), map(p.path("amount")),
                map(p.path("parties")), state, category.name(), aiLevel, p.path("reason_code").asString(null), version, clock.instant());
        return payments.findById(id).map(PaymentRecord::paymentVersion).defaultIfEmpty(-1L)
                .filter(stored -> version >= stored)
                .flatMap(stored -> payments.save(latest))
                .then();
    }

    public Mono<PaymentPage> list(UserContext user, String category, String search, int page, int size) {
        if (!user.canView()) {
            return caseService.denied(user, "view payments");
        }
        int safeSize = Math.min(Math.max(size, 1), 100);
        int safePage = Math.max(page, 0);
        boolean oldestFirst = PaymentCategory.PENDING_L3.name().equals(category);
        // a search text may also be an OFAC / UN number: those payments are found through the hits of their cases
        return cases.paymentIdsByListReference(search).flatMap(listed -> {
            Mono<List<PaymentRow>> rows = payments.list(category, search, listed, oldestFirst, safePage, safeSize).collectList()
                    .flatMap(found -> cases.latestByPayment(found.stream().map(PaymentRecord::paymentId).toList())
                            .map(byPayment -> found.stream().map(p -> PaymentRow.of(p, byPayment.get(p.paymentId()))).toList()));
            return Mono.zip(rows, payments.count(category, search, listed), counts())
                    .map(t -> new PaymentPage(t.getT1(), safePage, safeSize, t.getT2(), t.getT3()));
        });
    }

    private Mono<Map<String, Long>> counts() {
        return payments.countByCategory().collectList().map(found -> {
            Map<String, Long> out = new LinkedHashMap<>();
            out.put("ALL", 0L);
            for (PaymentCategory c : PaymentCategory.values()) {
                out.put(c.name(), 0L);
            }
            for (var row : found) {
                long n = ((Number) row.get("n")).longValue();
                out.merge(String.valueOf(row.get("_id")), n, Long::sum);
                out.merge("ALL", n, Long::sum);
            }
            return out;
        });
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> map(JsonNode n) {
        return n.isObject() ? mapper.convertValue(n, Map.class) : null;
    }
}

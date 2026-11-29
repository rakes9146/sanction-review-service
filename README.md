# sanction-review-service

The desk of the L3 sanctions officer. It turns `review.requested.v1` events into **cases**, lets officers claim a case and decide, and sends the
decision to the orchestrator as a **command**. It never changes a payment itself: a decision counts only when the orchestrator confirms it on `review.status.v1`.
Java 21, Spring Boot 4 WebFlux, MongoDB, Kafka, REST + SSE for the React UI. Synthetic data only.

Skill: `service-skills/sanction-review-service/SKILL.md`. Port **8084**. API contract: `GET /openapi.yaml` (also `src/main/resources/static/openapi.yaml`).

## Flow

```
orchestrator --review.requested.v1--> [case OPEN] --claim--> [CLAIMED] --POST decision (202)--> [DECISION_PENDING]
                                                                    | outbox -> review.decision.command.v1 -> orchestrator
orchestrator --review.status.v1 (APPLIED)------> RELEASED/REJECTED/BLOCKED -> CLOSED | RFI_PENDING -> RFI_WAITING | else OPEN
                                  (NOT_APPLIED)-> back to CLAIMED (same officer) with the reason + the current payment version
orchestrator --payment.status.v1 REVIEW_PENDING_L3 (RFI window over)--> RFI_WAITING -> OPEN, flagged rfi_reply
no answer in 60 s -> decision NO_RESPONSE (case stays locked; a late answer still counts)
```

* Topics in: `review.requested.v1`, `review.status.v1`, `payment.status.v1`. Out: `review.decision.command.v1`, `audit.events.v1`, `review.dlq.v1`. Key = `payment_id`.
* Every state change writes an audit event (`CASE_CREATED`, `CASE_VIEWED`, `CASE_CLAIMED`, `DECISION_SUBMITTED`, `DECISION_PUBLISHED`, `DECISION_APPLIED`, `AUTH_DENIED` ...).
* QA cases (`tier = QA`) are payments the AI already released. Each carries `ai_level` (L1 = cleared on the score alone, L2 = after the L2 pass). An officer validates it with `QA_CONFIRM` (stored as `qa_outcome` CONFIRMED) or `QA_ESCALATE` (ESCALATED), with who and when; the decision is recorded here and **never** sent to the orchestrator (open decision REVIEW-3).
* Payment list: `GET /payments?category=` returns every payment and where it stands (`AUTO_RELEASED` by screening, `AI_RELEASED`, `PENDING_L3`, `L3_RELEASED`, `REJECTED_OR_BLOCKED`, `IN_PROGRESS`) with the count per category. It is built from `payment.status.v1`; payments from before this was added are loaded once with `scripts/backfill-payment-records.js`.

## Run

```
./gradlew bootRun --args='--spring.profiles.active=dev'      # needs Kafka + Mongo (replica set) - see docker/docker-compose.yml
./gradlew test                                               # 7 unit tests
./gradlew integrationTest                                    # 28 end-to-end tests, Testcontainers Kafka + Mongo (Docker needed)
docker compose -f ../service-skills/_shared/docker-compose.infra.yml -f docker/docker-compose.yml up --build
```

Settings (env): `KAFKA_BOOTSTRAP`, `MONGO_URI`, `REVIEW_JWT_HS256_SECRET`, `REVIEW_CORS_ORIGIN` (default `http://localhost:5173`), `REVIEW_DEV_AUTH` (default false),
`REVIEW_STATUS_TIMEOUT_S` (60), `REVIEW_DEFAULT_DUE_HOURS` (24), `REVIEW_HIGH_PRIORITY_FLOORS` (G-01,G-02,G-05), `REVIEW_DECISIONS_PER_MINUTE` (10), `REVIEW_AUTO_CLAIM` (false).

## For the React developer

1. **Token.** `Authorization: Bearer <JWT>` (HS256), `sub` = user id, `roles` = `L3_OFFICER` and/or `VIEWER`. On a dev machine with `REVIEW_DEV_AUTH=true`:
   `POST /dev/token {"user_id":"alice"}` returns a token for a seeded reviewer (alice, bob = officers; viewer1 = viewer). `GET /api/v1/review/me` tells you which buttons to show.
2. **Queue.** `GET /api/v1/review/cases?status=OPEN&tier=L3&page=0&size=20` - HIGH priority first, then earliest `due_at`. Filters: `status`, `tier`, `assignee`.
3. **Case pack.** `GET /cases/{id}` returns the case, the cited clause **text** (no other service needed), draft RFI / notice, timeline - and an **`ETag`** header. The ETag is the payment version.
4. **Claim.** `POST /cases/{id}/claim` (own claim again = fine, someone else's = 409), `POST /cases/{id}/release-claim`.
5. **Decide.** `POST /cases/{id}/decisions` with `Idempotency-Key: <new uuid per attempt>`, `If-Match: <the ETag>` and `{"decision":"BLOCK","reason":"at least 10 characters"}`
   (`REQUEST_INFO` also needs `rfi_text`). **`202` means saved and queued, not applied.**
   Keep the same Idempotency-Key when you retry after a network error: same body = the original answer, other body = 409.
6. **Follow it.** `GET /cases/{id}/decisions/{decisionId}` or the stream: `PENDING_PUBLICATION -> PENDING_PROCESSING -> APPLIED | NOT_APPLIED (reason) | NO_RESPONSE`.
   On `NOT_APPLIED` or `412` reload the case (new ETag) and show what changed.
7. **Live updates.** `new EventSource('/api/v1/review/stream?access_token=' + jwt)` - events `case.created`, `case.updated`, `decision.progress` carry ids and statuses only; reload the item.
   The query token is accepted on this path only (EventSource cannot send headers).
8. **Errors** are `application/problem+json`: 400 input, 401 token, 403 role, 404, 409 claim/idempotency conflict, 412 stale version, 429 (10 decisions per minute per user).

## Decisions I took where the skill left room

| Topic | Decision |
|---|---|
| ETag / If-Match | The ETag is the **payment version** (the value the orchestrator checks as `expected_payment_version`), not the case row version. SKILL.md was corrected. |
| Missing `If-Match` / `Idempotency-Key` | 400, not a default. A decision without them could hide a stale view. |
| Claim (REVIEW-2) | Required before deciding (`REVIEW_AUTO_CLAIM=false`). |
| Due time (REVIEW-4) | `due_at` from the event, else created + 24 h. `overdue` is computed on read. |
| QA decisions (REVIEW-3) | Recorded locally, closed at once, never published. |
| Re-open | Only by the same `case_id` (via `payment.status` REVIEW_PENDING_L3 or a new `review.requested`); the first one wins, the second is a no-op. |
| Four-eyes (REVIEW-5) | **Not implemented.** |
| Not applied | The case goes back to the same officer as CLAIMED, with the reason and the current version. |

## Known limits

* SSE and the rate limiter live in memory: correct for one instance; several instances need a shared bus (Redis / Kafka) and a shared counter.
* The outbox relay polls Mongo; a row whose three attempts fail stays PENDING and is retried every 5 s (never dropped).
* HS256 secret from the environment; swap the `ReactiveJwtDecoder` bean for a JWKS one when the bank identity provider is known.
* Tested against real Kafka and Mongo (Testcontainers) over a real HTTP port. The Docker image has not been built here.
* More on the reactive patterns: `docs/REACTIVE_NOTES.md`.

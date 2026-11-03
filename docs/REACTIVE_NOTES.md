# Reactive notes (patterns used in this service)

Rules: every I/O method returns `Mono` / `Flux`; business code never calls `.block()`. The only subscriptions are the lifecycle components
(`ReactiveKafkaListener`, `OutboxRelay`, `DecisionTimeoutWatcher`). `SeedLoader` blocks once at start-up, before the consumers start.

**One transaction for a decision: `as(tx::transactional)`** - the decision row, the case change (CLAIMED -> DECISION_PENDING), the outbox row and the
`DECISION_SUBMITTED` audit row commit together or not at all. If the outbox insert fails, the officer gets a 5xx and nothing is saved
(`anOutboxFailureRollsTheWholeDecisionBack`). The Kafka send is NOT in the transaction: the relay does it afterwards.

**A guarded `findAndModify` is the lock** - `claim` filters on `status = OPEN`, `startDecision` on `{status = CLAIMED, claimed_by = me, version = n}`.
An empty result means someone else was faster. No lock objects, no `synchronized`; two clicks at once cannot both win.

**Empty is a value, not an error (and a trap)** - `claim(...)` empty -> 409 through `switchIfEmpty`. But `refresh(...)` and `create(...)` complete empty
after a successful write, so `findById(...).flatMap(refresh).switchIfEmpty(create)` would run `create` after every successful refresh. `CaseService.onReviewRequested`
turns the lookup into an `Optional` first (`map(Optional::of).defaultIfEmpty(Optional.empty())`) and branches on that.

**`onErrorResume(DuplicateKeyException)`** - "already done" is a normal branch for `IdempotentRunner` (event seen before) and for the decision insert
(same Idempotency-Key: compare the body hash, then replay the stored answer or answer 409).

**Hot stream for the browser: `Sinks.many().multicast().directBestEffort()`** - `StreamBus.publish` pushes ids and statuses; every open `/stream` subscribes.
`directBestEffort` drops events for a slow client instead of blocking the writer, which is right for "something changed, reload". The controller adds an immediate comment
(`connected`, so the headers are flushed) and a 15 s keep-alive with `Flux.merge(events, heartbeat)`.

**Outbox relay: `Flux.interval(...).onBackpressureDrop().concatMap(...)`** - the poll loop never piles up and keeps order. A row is sent with `retryWhen(Retry.fixedDelay(3, 500 ms))` and the
same `event_id`; after the third failure the row stays PENDING with `next_attempt_at` 5 s ahead (it is never marked failed - a decision must not be lost).

**A timer as a stream: `DecisionTimeoutWatcher`** - every few seconds `findWaitingSince(now - status-timeout)` marks old PENDING_PROCESSING decisions `NO_RESPONSE`. The case stays DECISION_PENDING and
claimed, and a late `review.status` still wins (`applyAnswer` accepts PENDING_PROCESSING and NO_RESPONSE).

**Commit after work** - the Kafka listener commits the offset only after the handler's Mono completed; a failure after 3 attempts goes to `review.dlq.v1` and the offset moves on.

**Rate limit** - `DecisionRateLimiter` is an in-memory sliding window per user (10 per minute). With several instances each has its own window; move it to Redis if that matters.

package com.poc.sanction.review.service;

import java.util.Map;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * Live changes for the UI (Server-Sent Events): case.created, case.updated, decision.progress. In memory, one instance: the events carry ids
 * and statuses only, so the UI re-reads what it needs with the REST calls (and the case pack never travels on the stream).
 */
@Component
public class StreamBus {

    /** @param type case.created | case.updated | decision.progress */
    public record StreamEvent(String type, Map<String, Object> data) {
    }

    private final Sinks.Many<StreamEvent> sink = Sinks.many().multicast().directBestEffort();

    /** Synchronized: a Sink needs emissions one at a time, and events are published from several threads. */
    public synchronized void publish(String type, Map<String, Object> data) {
        sink.tryEmitNext(new StreamEvent(type, data));
    }

    public Flux<StreamEvent> events() {
        return sink.asFlux();
    }
}

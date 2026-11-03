package com.poc.sanction.review.web;

import com.poc.sanction.review.service.StreamBus;
import com.poc.sanction.review.service.UserContext;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

/**
 * Live changes for the queue: events case.created, case.updated, decision.progress (ids and statuses only, no case pack). A comment line every
 * 15 s keeps proxies from closing the connection. A browser EventSource cannot send an Authorization header, so for THIS path only the JWT may
 * also be given as ?access_token=... (see SecurityConfig).
 */
@RestController
@RequestMapping("/api/v1/review")
public class StreamController {

    private final StreamBus bus;

    public StreamController(StreamBus bus) {
        this.bus = bus;
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<Map<String, Object>>> stream(@AuthenticationPrincipal Jwt jwt) {
        UserContext user = Users.from(jwt);
        if (!user.canView()) {
            return Flux.error(ApiException.forbidden("role not allowed to view the stream"));
        }
        AtomicLong ids = new AtomicLong();
        Flux<ServerSentEvent<Map<String, Object>>> events = bus.events().map(e -> ServerSentEvent.<Map<String, Object>>builder(e.data())
                .event(e.type()).id(Long.toString(ids.incrementAndGet())).build());
        Flux<ServerSentEvent<Map<String, Object>>> heartbeat = Flux.interval(Duration.ofSeconds(15))
                .map(t -> ServerSentEvent.<Map<String, Object>>builder().comment("keep-alive").build());
        // an immediate comment flushes the response headers, so the browser (and a test) knows the stream is open
        Flux<ServerSentEvent<Map<String, Object>>> hello = Flux.just(ServerSentEvent.<Map<String, Object>>builder().comment("connected").build());
        return hello.concatWith(Flux.merge(events, heartbeat));
    }
}

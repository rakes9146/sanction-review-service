package com.poc.sanction.review.config;

import java.nio.charset.StandardCharsets;
import java.util.List;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.converter.Converter;
import org.springframework.http.HttpMethod;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.NimbusReactiveJwtDecoder;
import org.springframework.security.oauth2.jwt.ReactiveJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.oauth2.server.resource.authentication.ReactiveJwtAuthenticationConverterAdapter;
import org.springframework.security.oauth2.server.resource.web.server.authentication.ServerBearerTokenAuthenticationConverter;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.authentication.ServerAuthenticationConverter;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.reactive.CorsConfigurationSource;
import org.springframework.web.cors.reactive.UrlBasedCorsConfigurationSource;
import reactor.core.publisher.Mono;

/**
 * REVIEW-1: JWT (HS256, secret from the environment) with a roles claim (L3_OFFICER, VIEWER) and sub as the user id. The service layer checks
 * the roles again, so a missing check in a new endpoint cannot open a hole. A missing, expired or badly signed token is a 401. Swap the decoder
 * bean for a JWKS one when the bank identity provider is known; nothing else changes.
 */
@Configuration
@EnableWebFluxSecurity
public class SecurityConfig {

    @Bean
    SecurityWebFilterChain securityFilterChain(ServerHttpSecurity http, Converter<Jwt, reactor.core.publisher.Mono<AbstractAuthenticationToken>> jwtConverter,
                                               ServerAuthenticationConverter bearerConverter, CorsConfigurationSource cors) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)               // stateless API with bearer tokens, no cookies
                .cors(c -> c.configurationSource(cors))
                .authorizeExchange(ex -> ex
                        .pathMatchers(HttpMethod.OPTIONS, "/**").permitAll()
                        .pathMatchers(HttpMethod.GET, "/actuator/health/**", "/openapi.yaml").permitAll()
                        .pathMatchers(HttpMethod.POST, "/dev/token").permitAll()       // answers 404 unless review.dev-auth-enabled
                        .pathMatchers("/api/v1/review/**").authenticated()
                        .anyExchange().denyAll())
                .oauth2ResourceServer(rs -> rs.bearerTokenConverter(bearerConverter).jwt(jwt -> jwt.jwtAuthenticationConverter(jwtConverter)))
                .build();
    }

    /** Authorization header everywhere; ?access_token= is accepted ONLY on the SSE stream, because EventSource cannot set headers. */
    @Bean
    ServerAuthenticationConverter bearerConverter() {
        ServerBearerTokenAuthenticationConverter headerOnly = new ServerBearerTokenAuthenticationConverter();
        ServerBearerTokenAuthenticationConverter withQuery = new ServerBearerTokenAuthenticationConverter();
        withQuery.setAllowUriQueryParameter(true);
        return exchange -> exchange.getRequest().getPath().value().endsWith("/stream") ? withQuery.convert(exchange) : headerOnly.convert(exchange);
    }

    @Bean
    Converter<Jwt, Mono<AbstractAuthenticationToken>> jwtConverter() {
        JwtGrantedAuthoritiesConverter authorities = new JwtGrantedAuthoritiesConverter();
        authorities.setAuthoritiesClaimName("roles");
        authorities.setAuthorityPrefix("ROLE_");
        JwtAuthenticationConverter converter = new JwtAuthenticationConverter();
        converter.setJwtGrantedAuthoritiesConverter(authorities);
        return new ReactiveJwtAuthenticationConverterAdapter(converter);
    }

    @Bean
    ReactiveJwtDecoder jwtDecoder(ReviewProperties props) {
        byte[] secret = props.jwtHs256Secret().getBytes(StandardCharsets.UTF_8);
        return NimbusReactiveJwtDecoder.withSecretKey(new SecretKeySpec(secret, "HmacSHA256")).macAlgorithm(MacAlgorithm.HS256).build();
    }

    /** CORS: only the React dev origin from configuration. */
    @Bean
    CorsConfigurationSource corsConfigurationSource(ReviewProperties props) {
        CorsConfiguration c = new CorsConfiguration();
        c.setAllowedOrigins(List.of(props.corsAllowedOrigin()));
        c.setAllowedMethods(List.of("GET", "POST", "OPTIONS"));
        c.setAllowedHeaders(List.of("Authorization", "Content-Type", "Idempotency-Key", "If-Match", "Last-Event-ID"));
        c.setExposedHeaders(List.of("ETag"));
        c.setMaxAge(3600L);
        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", c);
        return source;
    }
}

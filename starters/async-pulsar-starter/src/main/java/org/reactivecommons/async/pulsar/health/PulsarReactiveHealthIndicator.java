package org.reactivecommons.async.pulsar.health;

import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import org.reactivecommons.async.starter.config.health.RCHealth;
import org.reactivecommons.async.starter.config.health.RCHealthIndicator;
import reactor.core.publisher.Mono;

import static org.reactivecommons.async.starter.config.health.ReactiveCommonsHealthIndicator.DOMAIN;
import static org.reactivecommons.async.starter.config.health.ReactiveCommonsHealthIndicator.VERSION;

@Log4j2
@RequiredArgsConstructor
public class PulsarReactiveHealthIndicator extends RCHealthIndicator {
    private final String domain;
    private final AsyncPulsarProps props;

    @Override
    public Mono<RCHealth> doHealthCheck(RCHealth.RCHealthBuilder builder) {
        builder.withDetail(DOMAIN, domain);
        return checkPulsarHealth()
                .map(version -> builder.up().withDetail(VERSION, version).build())
                .onErrorReturn(builder.down().build());
    }

    private Mono<String> checkPulsarHealth() {
        // Basic health check based on configuration
        return Mono.fromCallable(() -> {
            if (props.getConnectionProperties() != null && 
                props.getConnectionProperties().getServiceUrl() != null) {
                return "pulsar-healthy";
            }
            throw new RuntimeException("Pulsar service URL not configured");
        })
                .doOnError(e -> log.error("Error checking Pulsar health in domain {}", domain, e));
    }

}

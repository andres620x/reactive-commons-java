package org.reactivecommons.async.pulsar;

import io.micrometer.core.instrument.MeterRegistry;
import org.reactivecommons.api.domain.DomainEventBus;
import org.reactivecommons.async.api.DirectAsyncGateway;
import org.reactivecommons.async.commons.DiscardNotifier;
import org.reactivecommons.async.commons.HandlerResolver;
import org.reactivecommons.async.commons.ext.CustomReporter;
import org.reactivecommons.async.commons.reply.ReactiveReplyRouter;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageListener;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageSender;
import org.reactivecommons.async.pulsar.communications.topology.TopologyCreator;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import org.reactivecommons.async.pulsar.converters.json.PulsarJacksonMessageConverter;
import org.reactivecommons.async.pulsar.health.PulsarReactiveHealthIndicator;
import org.reactivecommons.async.pulsar.listeners.ApplicationEventListener;
import org.reactivecommons.async.pulsar.listeners.ApplicationNotificationsListener;
import org.reactivecommons.async.starter.broker.BrokerProvider;
import org.reactivecommons.async.starter.config.health.RCHealth;
import org.springframework.boot.ssl.SslBundles;
import reactor.core.publisher.Mono;

public record PulsarBrokerProvider(String domain,
                                   AsyncPulsarProps props,
                                   ReactiveReplyRouter router,
                                   PulsarJacksonMessageConverter converter,
                                   MeterRegistry meterRegistry,
                                   CustomReporter errorReporter,
                                   PulsarReactiveHealthIndicator healthIndicator,
                                   ReactiveMessageListener receiver,
                                   ReactiveMessageSender sender,
                                   DiscardNotifier discardNotifier,
                                   TopologyCreator topologyCreator,
                                   SslBundles sslBundles) implements BrokerProvider<AsyncPulsarProps> {
    @Override
    public DomainEventBus getDomainBus() {
        return new PulsarDomainEventBus(sender);
    }

    @Override
    public DirectAsyncGateway getDirectAsyncGateway() {
        return new PulsarDirectAsyncGateway();
    }

    @Override
    public void listenDomainEvents(HandlerResolver resolver) {
        if (!props.getDomain().isIgnoreThisListener() && !resolver.getEventListeners().isEmpty()) {
            ApplicationEventListener eventListener = new ApplicationEventListener(receiver,
                    resolver,
                    converter,
                    props.getWithDLQRetry(),
                    props.getCreateTopology(),
                    props.getMaxRetries(),
                    props.getRetryDelay(),
                    discardNotifier,
                    errorReporter,
                    props.getAppName());
            eventListener.startListener(topologyCreator);
        }
    }

    @Override
    public void listenNotificationEvents(HandlerResolver resolver) {
        if (!resolver.getNotificationListeners().isEmpty()) {
            ApplicationNotificationsListener notificationEventListener = new ApplicationNotificationsListener(receiver,
                    resolver,
                    converter,
                    props.getWithDLQRetry(),
                    props.getCreateTopology(),
                    props.getMaxRetries(),
                    props.getRetryDelay(),
                    discardNotifier,
                    errorReporter,
                    props.getAppName());
            notificationEventListener.startListener(topologyCreator);
        }
    }

    @Override
    public void listenCommands(HandlerResolver resolver) {
        // Implemented in the future
    }

    @Override
    public void listenQueries(HandlerResolver resolver) {
        // May be implemented in the future
    }

    @Override
    public void listenQueues(HandlerResolver resolver) {
        // May be implemented in the future
    }

    @Override
    public void listenReplies() {
        // May be implemented in the future
    }

    @Override
    public Mono<RCHealth> healthCheck() {
        return healthIndicator.health();
    }
}

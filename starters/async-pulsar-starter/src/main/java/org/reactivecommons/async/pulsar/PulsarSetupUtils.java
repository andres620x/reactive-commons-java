package org.reactivecommons.async.pulsar;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.reactivecommons.async.commons.DLQDiscardNotifier;
import org.reactivecommons.async.commons.DiscardNotifier;
import org.reactivecommons.async.commons.converters.MessageConverter;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageListener;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageSender;
import org.reactivecommons.async.pulsar.communications.topology.PulsarCustomizations;
import org.reactivecommons.async.pulsar.communications.topology.TopologyCreator;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PulsarSetupUtils {

    private static final int DEFAULT_MAX_CONCURRENCY = 12;

    public static DiscardNotifier createDiscardNotifier(MessageConverter converter, ReactiveMessageSender sender) {
        return new DLQDiscardNotifier(new PulsarDomainEventBus(sender), converter);
    }

    public static TopologyCreator createTopologyCreator(AsyncPulsarProps config, PulsarCustomizations customizations) {
        return new TopologyCreator(customizations, config.getCheckExistingTopics());
    }

    public static ReactiveMessageSender createMessageSender(MessageConverter converter, TopologyCreator topologyCreator) {
        return new ReactiveMessageSender(converter, topologyCreator, ignoredMessage -> Mono.empty());
    }

    public static ReactiveMessageListener createMessageListener() {
        return new ReactiveMessageListener((ignoredGroupId, ignoredTopics) -> Flux.empty(), DEFAULT_MAX_CONCURRENCY);
    }

}

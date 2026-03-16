package org.reactivecommons.async.pulsar.communications;

import lombok.RequiredArgsConstructor;
import org.reactivecommons.async.commons.converters.MessageConverter;
import org.reactivecommons.async.pulsar.PulsarMessage;
import org.reactivecommons.async.pulsar.communications.topology.TopologyCreator;
import reactor.core.publisher.Mono;

import java.util.function.Function;

@RequiredArgsConstructor
public class ReactiveMessageSender {
    private final MessageConverter messageConverter;
    private final TopologyCreator topologyCreator;
    private final Function<PulsarMessage, Mono<Void>> sender;

    public <V> Mono<Void> send(V message) {
        PulsarMessage pulsarMessage = (PulsarMessage) messageConverter.toMessage(message);
        topologyCreator.checkTopic(pulsarMessage.getProperties().getTopic());
        return sender.apply(pulsarMessage);
    }
}

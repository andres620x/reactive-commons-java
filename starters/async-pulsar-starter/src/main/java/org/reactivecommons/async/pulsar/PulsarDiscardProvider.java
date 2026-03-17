package org.reactivecommons.async.pulsar;

import lombok.RequiredArgsConstructor;
import org.reactivecommons.async.commons.DiscardNotifier;
import org.reactivecommons.async.commons.converters.MessageConverter;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageSender;
import org.reactivecommons.async.pulsar.communications.topology.PulsarCustomizations;
import org.reactivecommons.async.pulsar.communications.topology.TopologyCreator;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import org.reactivecommons.async.starter.broker.DiscardProvider;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@RequiredArgsConstructor
public class PulsarDiscardProvider implements DiscardProvider {
    private final AsyncPulsarProps props;
    private final MessageConverter converter;
    private final PulsarCustomizations customizations;
    private final Map<Boolean, DiscardNotifier> discardNotifier = new ConcurrentHashMap<>();

    @Override
    public DiscardNotifier get() {
        return discardNotifier.computeIfAbsent(true, this::buildDiscardNotifier);
    }

    private DiscardNotifier buildDiscardNotifier(boolean ignored) {
        TopologyCreator creator = PulsarSetupUtils.createTopologyCreator(props, customizations);
        ReactiveMessageSender sender = PulsarSetupUtils.createMessageSender(props, converter, creator);
        return PulsarSetupUtils.createDiscardNotifier(converter, sender);
    }
}

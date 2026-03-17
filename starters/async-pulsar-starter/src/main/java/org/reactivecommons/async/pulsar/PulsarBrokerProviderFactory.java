package org.reactivecommons.async.pulsar;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import org.reactivecommons.async.commons.DiscardNotifier;
import org.reactivecommons.async.commons.ext.CustomReporter;
import org.reactivecommons.async.commons.reply.ReactiveReplyRouter;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageListener;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageSender;
import org.reactivecommons.async.pulsar.communications.topology.PulsarCustomizations;
import org.reactivecommons.async.pulsar.communications.topology.TopologyCreator;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import org.reactivecommons.async.pulsar.converters.json.PulsarJacksonMessageConverter;
import org.reactivecommons.async.pulsar.health.PulsarReactiveHealthIndicator;
import org.reactivecommons.async.starter.broker.BrokerProvider;
import org.reactivecommons.async.starter.broker.BrokerProviderFactory;
import org.reactivecommons.async.starter.broker.DiscardProvider;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.stereotype.Service;

@Service("pulsar")
@RequiredArgsConstructor
public class PulsarBrokerProviderFactory implements BrokerProviderFactory<AsyncPulsarProps> {
    private final ReactiveReplyRouter router;
    private final PulsarJacksonMessageConverter converter;
    private final MeterRegistry meterRegistry;
    private final CustomReporter errorReporter;
    private final PulsarCustomizations customizations;
    private final SslBundles sslBundles;

    @Override
    public String getBrokerType() {
        return "pulsar";
    }

    @Override
    public DiscardProvider getDiscardProvider(AsyncPulsarProps props) {
        return new PulsarDiscardProvider(props, converter, customizations);
    }

    @Override
    public BrokerProvider<AsyncPulsarProps> getProvider(String domain, AsyncPulsarProps props,
                                                        DiscardProvider discardProvider) {
        TopologyCreator creator = PulsarSetupUtils.createTopologyCreator(props, customizations);
        ReactiveMessageSender sender = PulsarSetupUtils.createMessageSender(props, converter, creator);
        ReactiveMessageListener listener = PulsarSetupUtils.createMessageListener(props);
        PulsarReactiveHealthIndicator healthIndicator = new PulsarReactiveHealthIndicator(domain, props);
        DiscardNotifier discardNotifier;
        if (props.isUseDiscardNotifierPerDomain()) {
            discardNotifier = PulsarSetupUtils.createDiscardNotifier(converter, sender);
        } else {
            discardNotifier = discardProvider.get();
        }
        return new PulsarBrokerProvider(domain, props, router, converter, meterRegistry, errorReporter,
                healthIndicator, listener, sender, discardNotifier, creator, sslBundles);
    }

}

package org.reactivecommons.async.pulsar;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.reactivecommons.async.commons.ext.CustomReporter;
import org.reactivecommons.async.commons.reply.ReactiveReplyRouter;
import org.reactivecommons.async.pulsar.communications.topology.PulsarCustomizations;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import org.reactivecommons.async.pulsar.converters.json.PulsarJacksonMessageConverter;
import org.reactivecommons.async.starter.broker.BrokerProvider;
import org.reactivecommons.async.starter.broker.BrokerProviderFactory;
import org.reactivecommons.async.starter.broker.DiscardProvider;
import org.springframework.boot.ssl.SslBundles;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

@ExtendWith(MockitoExtension.class)
class PulsarBrokerProviderFactoryTest {
    private final ReactiveReplyRouter router = new ReactiveReplyRouter();
    @Mock
    private PulsarJacksonMessageConverter converter;
    @Mock
    private MeterRegistry meterRegistry;
    @Mock
    private CustomReporter errorReporter;
    @Mock
    private PulsarCustomizations customizations;
    @Mock
    private SslBundles sslBundles;

    private BrokerProviderFactory<AsyncPulsarProps> providerFactory;

    @BeforeEach
    void setUp() {
        providerFactory = new PulsarBrokerProviderFactory(router, converter, meterRegistry, errorReporter,
                customizations, sslBundles);
    }

    @Test
    void shouldReturnBrokerType() {
        // Arrange
        // Act
        String brokerType = providerFactory.getBrokerType();
        // Assert
        assertEquals("pulsar", brokerType);
    }

    @Test
    void shouldReturnCreateDiscardProvider() {
        // Arrange
        AsyncPulsarProps props = new AsyncPulsarProps();
        props.setCheckExistingTopics(false);
        // Act
        DiscardProvider discardProvider = providerFactory.getDiscardProvider(props);
        // Assert
        assertThat(discardProvider).isInstanceOf(PulsarDiscardProvider.class);
    }

    @Test
    void shouldReturnBrokerProvider() {
        // Arrange
        AsyncPulsarProps props = new AsyncPulsarProps();
        props.setCheckExistingTopics(false);
        DiscardProvider discardProvider = providerFactory.getDiscardProvider(props);
        // Act
        BrokerProvider<AsyncPulsarProps> brokerProvider = providerFactory.getProvider("test-domain", props,
                discardProvider);
        // Assert
        assertThat(brokerProvider).isInstanceOf(PulsarBrokerProvider.class);
    }
}

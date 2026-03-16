package org.reactivecommons.async.starter.impl.common.pulsar;

import org.junit.jupiter.api.Test;
import org.reactivecommons.async.pulsar.PulsarBrokerProviderFactory;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarPropsDomain;
import org.reactivecommons.async.pulsar.converters.json.PulsarJacksonMessageConverter;
import org.reactivecommons.async.starter.config.ConnectionManager;
import org.reactivecommons.async.starter.config.ReactiveCommonsConfig;
import org.reactivecommons.async.starter.config.ReactiveCommonsListenersConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = {
        RCPulsarConfig.class,
        AsyncPulsarPropsDomain.class,
        PulsarBrokerProviderFactory.class,
        ReactiveCommonsConfig.class,
        ReactiveCommonsListenersConfig.class
})
class PulsarConfigTest {
    @Autowired
    private PulsarJacksonMessageConverter converter;
    @Autowired
    private ConnectionManager manager;

    @Test
    void shouldHasConverter() {
        assertThat(converter).isNotNull();
    }

    @Test
    void shouldHasManager() {
        assertThat(manager).isNotNull();
        assertThat(manager.getProviders()).isNotEmpty();
        assertThat(manager.getProviders().get("app").props().getAppName()).isEqualTo("async-pulsar-starter");
    }
}

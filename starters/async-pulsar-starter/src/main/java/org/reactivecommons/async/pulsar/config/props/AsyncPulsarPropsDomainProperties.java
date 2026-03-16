package org.reactivecommons.async.pulsar.config.props;

import lombok.NoArgsConstructor;
import org.reactivecommons.async.pulsar.config.PulsarProperties;
import org.reactivecommons.async.starter.props.GenericAsyncPropsDomainProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.Map;

@NoArgsConstructor
@ConfigurationProperties(prefix = "reactive.commons.pulsar")
public class AsyncPulsarPropsDomainProperties extends GenericAsyncPropsDomainProperties<AsyncPulsarProps, PulsarProperties> {

    public AsyncPulsarPropsDomainProperties(Map<String, ? extends AsyncPulsarProps> m) {
        super(m);
    }

    public static AsyncPropsDomainPropertiesBuilder<AsyncPulsarProps, PulsarProperties,
            AsyncPulsarPropsDomainProperties> builder() {
        return GenericAsyncPropsDomainProperties.builder(AsyncPulsarPropsDomainProperties.class);
    }
}

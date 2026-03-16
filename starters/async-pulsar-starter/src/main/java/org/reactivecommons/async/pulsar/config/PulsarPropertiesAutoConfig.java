package org.reactivecommons.async.pulsar.config;


import org.reactivecommons.async.pulsar.config.spring.PulsarPropertiesBase;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "spring.pulsar")
public class PulsarPropertiesAutoConfig extends PulsarPropertiesBase {
    public PulsarPropertiesAutoConfig() {
//        setServiceUrl("pulsar://localhost:6650");
    }
}

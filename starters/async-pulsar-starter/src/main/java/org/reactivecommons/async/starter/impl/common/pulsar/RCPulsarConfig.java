package org.reactivecommons.async.starter.impl.common.pulsar;

import org.reactivecommons.async.commons.converters.json.ObjectMapperSupplier;
import org.reactivecommons.async.pulsar.PulsarBrokerProviderFactory;
import org.reactivecommons.async.pulsar.communications.topology.PulsarCustomizations;
import org.reactivecommons.async.pulsar.config.PulsarProperties;
import org.reactivecommons.async.pulsar.config.PulsarPropertiesAutoConfig;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarPropsDomain;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarPropsDomainProperties;
import org.reactivecommons.async.pulsar.converters.json.PulsarJacksonMessageConverter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.DefaultSslBundleRegistry;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@EnableConfigurationProperties({PulsarPropertiesAutoConfig.class, AsyncPulsarPropsDomainProperties.class})
@Import({AsyncPulsarPropsDomain.class, PulsarBrokerProviderFactory.class})
public class RCPulsarConfig {

    @Bean
    @ConditionalOnMissingBean(PulsarCustomizations.class)
    public PulsarCustomizations defaultPulsarCustomizations() {
        return new PulsarCustomizations();
    }

    @Bean
    @ConditionalOnMissingBean(PulsarJacksonMessageConverter.class)
    public PulsarJacksonMessageConverter pulsarJacksonMessageConverter(ObjectMapperSupplier objectMapperSupplier) {
        return new PulsarJacksonMessageConverter(objectMapperSupplier.get());
    }

    @Bean
    @ConditionalOnMissingBean(AsyncPulsarPropsDomain.PulsarSecretFiller.class)
    public AsyncPulsarPropsDomain.PulsarSecretFiller defaultPulsarSecretFiller() {
        return (ignoredDomain, ignoredProps) -> {
        };
    }

    @Bean
    @ConditionalOnMissingBean(PulsarProperties.class)
    public PulsarProperties defaultPulsarProperties(PulsarPropertiesAutoConfig properties, ObjectMapperSupplier supplier) {
        return supplier.get().convertValue(properties, PulsarProperties.class);
    }

    @Bean
    @ConditionalOnMissingBean(SslBundles.class)
    public SslBundles defaultSslBundles() {
        return new DefaultSslBundleRegistry();
    }
}

package org.reactivecommons.async.pulsar.config.props;

import lombok.Getter;
import lombok.Setter;
import org.reactivecommons.async.pulsar.config.PulsarProperties;
import org.reactivecommons.async.starter.props.GenericAsyncPropsDomain;
import org.springframework.beans.factory.annotation.Value;

import java.lang.reflect.Constructor;

@Getter
@Setter
public class AsyncPulsarPropsDomain extends GenericAsyncPropsDomain<AsyncPulsarProps, PulsarProperties> {

    public AsyncPulsarPropsDomain(@Value("${spring.application.name}") String defaultAppName,
                                  PulsarProperties defaultPulsarProperties,
                                  AsyncPulsarPropsDomainProperties configured,
                                  PulsarSecretFiller pulsarSecretFiller) {
        super(defaultAppName, defaultPulsarProperties, configured, pulsarSecretFiller, AsyncPulsarProps.class,
                PulsarProperties.class);
    }

    @SuppressWarnings("unchecked")
    public static AsyncPropsDomainBuilder<AsyncPulsarProps, PulsarProperties, AsyncPulsarPropsDomainProperties,
            AsyncPulsarPropsDomain> builder() {
        return GenericAsyncPropsDomain.builder(PulsarProperties.class,
                AsyncPulsarPropsDomainProperties.class,
                (Constructor<AsyncPulsarPropsDomain>) AsyncPulsarPropsDomain.class.getDeclaredConstructors()[0]);
    }

    public interface PulsarSecretFiller extends GenericAsyncPropsDomain.SecretFiller<PulsarProperties> {
    }

}

package sample;

import org.reactivecommons.async.pulsar.config.PulsarProperties;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

@Configuration
public class PulsarConfig {

    @Bean
    @Primary
    public AsyncPulsarProps pulsarProps() {
        AsyncPulsarProps pulsarProps = new AsyncPulsarProps();
        pulsarProps.setCreateTopology(true);
        pulsarProps.setMaxRetries(5);
        pulsarProps.setRetryDelay(1000);
        pulsarProps.setWithDLQRetry(true);

        PulsarProperties properties = new PulsarProperties();
        properties.setServiceUrl("pulsar://localhost:6650");
        pulsarProps.setConnectionProperties(properties);

        return pulsarProps;
    }
}

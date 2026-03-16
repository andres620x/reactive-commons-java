/*
 * Properties for Apache Pulsar configuration.
 * 
 * Adapted from Kafka for Pulsar requirements.
 */

package org.reactivecommons.async.pulsar.config.spring;

import lombok.Getter;
import lombok.Setter;

import java.util.HashMap;
import java.util.Map;

/**
 * Base properties for Pulsar configuration.
 */
@Getter
@Setter
public class PulsarPropertiesBase {

    /**
     * Pulsar service URL
     */
    private String serviceUrl = "pulsar://localhost:6650";

    /**
     * Client ID to use for identification
     */
    private String clientId;

    /**
     * Additional properties for Pulsar client configuration
     */
    private final Map<String, String> properties = new HashMap<>();

    /**
     * Build Pulsar client configuration properties
     */
    public Map<String, Object> buildClientProperties() {
        Map<String, Object> props = new HashMap<>();
        props.put("serviceUrl", this.serviceUrl);
        if (this.clientId != null) {
            props.put("clientId", this.clientId);
        }
        props.putAll(this.properties);
        return props;
    }
}

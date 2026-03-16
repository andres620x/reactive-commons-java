package org.reactivecommons.async.pulsar;

import org.junit.jupiter.api.Test;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class PulsarBrokerProviderTest {

    @Test
    void shouldReturnBrokerType() {
        // Arrange
        AsyncPulsarProps props = new AsyncPulsarProps();
        props.setAppName("test-app");
        
        // Act
        String brokerType = props.getBrokerType();
        
        // Assert
        assertEquals("pulsar", brokerType);
    }

    @Test
    void shouldInitializeWithDefaultValues() {
        // Arrange & Act
        AsyncPulsarProps props = new AsyncPulsarProps();
        
        // Assert
        assertNotNull(props.getConnectionProperties());
        assertNotNull(props.getDomain());
    }
}

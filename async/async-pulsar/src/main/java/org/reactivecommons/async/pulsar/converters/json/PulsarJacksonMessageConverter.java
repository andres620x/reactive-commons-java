package org.reactivecommons.async.pulsar.converters.json;

import io.cloudevents.CloudEvent;
import org.reactivecommons.api.domain.DomainEvent;
import org.reactivecommons.async.commons.communications.Message;
import org.reactivecommons.async.commons.converters.json.JacksonMessageConverter;
import org.reactivecommons.async.commons.exceptions.MessageConversionException;
import org.reactivecommons.async.pulsar.PulsarMessage;
import org.reactivecommons.async.pulsar.PulsarMessage.PulsarMessageProperties;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

public class PulsarJacksonMessageConverter extends JacksonMessageConverter {

    public PulsarJacksonMessageConverter(ObjectMapper objectMapper) {
        super(objectMapper);
    }

    @Override
    public Message toMessage(Object object) {
        if (object instanceof PulsarMessage pulsarMessage) {
            return pulsarMessage;
        }
        byte[] bytes;
        try {
            String jsonString = this.objectMapper.writeValueAsString(object);
            bytes = jsonString.getBytes(StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new MessageConversionException(FAILED_TO_CONVERT_MESSAGE_CONTENT, e);
        }
        PulsarMessageProperties props = buildProperties(object);
        return new PulsarMessage(bytes, props, null);
    }

    private PulsarMessageProperties buildProperties(Object message) {
        PulsarMessageProperties props = new PulsarMessageProperties();
        Map<String, Object> headers = new HashMap<>();
        props.setHeaders(headers);

        if (message instanceof CloudEvent cloudEvent) {
            props.setKey(cloudEvent.getId());
            props.setTopic(cloudEvent.getType());

            headers.put(CONTENT_TYPE, APPLICATION_CLOUD_EVENT_JSON);
            return props;
        }

        if (message instanceof DomainEvent<?> domainEvent) {
            props.setKey(domainEvent.getEventId());
            props.setTopic(domainEvent.getName());

            headers.put(CONTENT_TYPE, APPLICATION_JSON);
            return props;
        }
        throw new IllegalArgumentException("Message type not supported: " + message.getClass().getName());
    }
}

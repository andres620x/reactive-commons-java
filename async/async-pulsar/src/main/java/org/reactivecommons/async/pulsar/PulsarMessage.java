package org.reactivecommons.async.pulsar;

import lombok.Data;
import org.reactivecommons.async.commons.communications.Message;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageRecord;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import static org.reactivecommons.async.pulsar.converters.json.PulsarJacksonMessageConverter.CONTENT_TYPE;

@Data
public class PulsarMessage implements Message {
    private final byte[] body;
    private final Properties properties;
    private final String type;

    @Data
    public static class PulsarMessageProperties implements Properties {
        private long contentLength;
        private String key;
        private String topic;
        private Map<String, Object> headers = new HashMap<>();

        @Override
        public String getContentType() {
            return (String) headers.get(CONTENT_TYPE);
        }
    }

    public static PulsarMessage fromDelivery(ReactiveMessageRecord receiverRecord) {
        return fromDelivery(receiverRecord, null);
    }

    public static PulsarMessage fromDelivery(ReactiveMessageRecord receiverRecord, String type) {
        return new PulsarMessage(receiverRecord.value(), createMessageProps(receiverRecord), type);
    }

    private static Properties createMessageProps(ReactiveMessageRecord receiverRecord) {
        final PulsarMessageProperties properties = new PulsarMessageProperties();
        properties.setHeaders(new HashMap<>(receiverRecord.headers()));
        properties.setKey(receiverRecord.key());
        properties.setTopic(receiverRecord.topic());
        properties.setContentLength(receiverRecord.value().length);
        return properties;
    }

    public static Map<String, Object> toHeadersMap(Map<String, String> headers) {
        Map<String, Object> parsedHeaders = new HashMap<>();
        headers.forEach((key, value) -> parsedHeaders.put(key, value));
        return parsedHeaders;
    }

    public static String toHeaderValue(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return String.valueOf(value);
    }
}

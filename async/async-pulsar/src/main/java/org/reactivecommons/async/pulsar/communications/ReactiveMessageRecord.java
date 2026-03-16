package org.reactivecommons.async.pulsar.communications;

import java.util.Map;

public interface ReactiveMessageRecord {
    String key();

    String topic();

    byte[] value();

    Map<String, Object> headers();

    void acknowledge();
}

package org.reactivecommons.async.pulsar.communications;

import lombok.RequiredArgsConstructor;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.function.BiFunction;

@RequiredArgsConstructor
public class ReactiveMessageListener {
    private final BiFunction<String, List<String>, Flux<ReactiveMessageRecord>> listener;
    private final int maxConcurrency;

    public Flux<ReactiveMessageRecord> listen(String groupId, List<String> topics) {
        return listener.apply(groupId, topics);
    }

    public int getMaxConcurrency() {
        return maxConcurrency;
    }
}

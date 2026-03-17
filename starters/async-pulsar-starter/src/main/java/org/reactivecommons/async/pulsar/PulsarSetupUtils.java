package org.reactivecommons.async.pulsar;

import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.reactive.client.adapter.AdaptedReactivePulsarClientFactory;
import org.apache.pulsar.reactive.client.api.MessageSpec;
import org.apache.pulsar.reactive.client.api.MessageSpecBuilder;
import org.apache.pulsar.reactive.client.api.ReactivePulsarClient;
import org.reactivecommons.async.commons.DLQDiscardNotifier;
import org.reactivecommons.async.commons.DiscardNotifier;
import org.reactivecommons.async.commons.converters.MessageConverter;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageListener;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageSender;
import org.reactivecommons.async.pulsar.communications.ReactiveMessageRecord;
import org.reactivecommons.async.pulsar.communications.topology.PulsarCustomizations;
import org.reactivecommons.async.pulsar.communications.topology.TopologyCreator;
import org.reactivecommons.async.pulsar.config.props.AsyncPulsarProps;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

@NoArgsConstructor(access = AccessLevel.PRIVATE)
public final class PulsarSetupUtils {

    private static final int DEFAULT_MAX_CONCURRENCY = 12;

    public static DiscardNotifier createDiscardNotifier(MessageConverter converter, ReactiveMessageSender sender) {
        return new DLQDiscardNotifier(new PulsarDomainEventBus(sender), converter);
    }

    public static TopologyCreator createTopologyCreator(AsyncPulsarProps config, PulsarCustomizations customizations) {
        return new TopologyCreator(customizations, config.getCheckExistingTopics());
    }

    public static ReactiveMessageSender createMessageSender(AsyncPulsarProps config,
                                                            MessageConverter converter,
                                                            TopologyCreator topologyCreator) {
        final AtomicReference<ReactivePulsarClient> reactiveClientRef = new AtomicReference<>();
        final Map<String, org.apache.pulsar.reactive.client.api.ReactiveMessageSender<byte[]>> sendersByTopic =
                new ConcurrentHashMap<>();

        return new ReactiveMessageSender(converter, topologyCreator, message -> {
            ReactivePulsarClient reactiveClient = reactiveClientRef.updateAndGet(existing ->
                    existing != null ? existing : createReactiveClient(config));

            org.apache.pulsar.reactive.client.api.ReactiveMessageSender<byte[]> sender =
                    sendersByTopic.computeIfAbsent(message.getProperties().getTopic(), topic ->
                            reactiveClient.messageSender(Schema.BYTES)
                                    .topic(topic)
                                    .build());

            MessageSpecBuilder<byte[]> builder = MessageSpec.builder(message.getBody());
            if (message.getProperties().getKey() != null) {
                builder.key(message.getProperties().getKey());
            }
            Map<String, String> headers = message.getProperties().getHeaders().entrySet().stream()
                    .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey,
                            entry -> PulsarMessage.toHeaderValue(entry.getValue())));
            if (!headers.isEmpty()) {
                builder.properties(headers);
            }

            return sender.sendOne(builder.build()).then();
        });
    }

    private static ReactivePulsarClient createReactiveClient(AsyncPulsarProps config) {
        return AdaptedReactivePulsarClientFactory.create(createPulsarClient(config));
    }

    public static ReactiveMessageListener createMessageListener(AsyncPulsarProps config) {
        final AtomicReference<PulsarClient> clientRef = new AtomicReference<>();
        final Map<String, Consumer<byte[]>> consumersBySubscription = new ConcurrentHashMap<>();

        return new ReactiveMessageListener((groupId, topics) -> {
            if (topics == null || topics.isEmpty()) {
                return Flux.empty();
            }

            String consumerKey = buildConsumerKey(groupId, topics);
            Consumer<byte[]> consumer = consumersBySubscription.computeIfAbsent(consumerKey,
                    ignored -> createConsumer(clientRef, config, groupId, topics));

            return Flux.<ReactiveMessageRecord>create(sink -> receiveLoop(consumer, sink))
                    .doFinally(ignored -> closeConsumer(consumersBySubscription, consumerKey));
        }, DEFAULT_MAX_CONCURRENCY);
    }

    private static void receiveLoop(Consumer<byte[]> consumer, FluxSink<ReactiveMessageRecord> sink) {
        if (sink.isCancelled()) {
            return;
        }

        consumer.receiveAsync().whenComplete((message, error) -> {
            if (error != null) {
                sink.error(error);
                return;
            }

            sink.next(toRecord(consumer, message));
            receiveLoop(consumer, sink);
        });
    }

    private static Consumer<byte[]> createConsumer(AtomicReference<PulsarClient> clientRef,
                                                   AsyncPulsarProps config,
                                                   String groupId,
                                                   List<String> topics) {
        PulsarClient client = clientRef.updateAndGet(existing -> existing != null ? existing : createPulsarClient(config));
        try {
            return client.newConsumer(Schema.BYTES)
                    .subscriptionName(groupId)
                    .subscriptionType(SubscriptionType.Shared)
                    .topics(topics)
                    .subscribe();
        } catch (PulsarClientException e) {
            throw new IllegalStateException("Unable to create Pulsar consumer", e);
        }
    }

    private static ReactiveMessageRecord toRecord(Consumer<byte[]> consumer, Message<byte[]> message) {
        return new ReactiveMessageRecord() {
            @Override
            public String key() {
                return message.hasKey() ? message.getKey() : message.getMessageId().toString();
            }

            @Override
            public String topic() {
                return normalizeTopicName(message.getTopicName());
            }

            @Override
            public byte[] value() {
                return message.getData();
            }

            @Override
            public Map<String, Object> headers() {
                return PulsarMessage.toHeadersMap(message.getProperties());
            }

            @Override
            public void acknowledge() {
                consumer.acknowledgeAsync(message);
            }
        };
    }

    private static String buildConsumerKey(String groupId, List<String> topics) {
        List<String> sortedTopics = new ArrayList<>(topics);
        sortedTopics.sort(String::compareTo);
        return groupId + "::" + String.join(",", sortedTopics);
    }

    private static String normalizeTopicName(String topicName) {
        if (topicName == null || topicName.isBlank()) {
            return "";
        }
        int lastSlash = topicName.lastIndexOf('/');
        String normalized = lastSlash >= 0 && lastSlash < topicName.length() - 1
                ? topicName.substring(lastSlash + 1)
                : topicName;
        return normalized.replaceFirst("-partition-\\d+$", "");
    }

    private static void closeConsumer(Map<String, Consumer<byte[]>> consumersBySubscription, String consumerKey) {
        Consumer<byte[]> consumer = consumersBySubscription.remove(consumerKey);
        if (consumer != null) {
            consumer.closeAsync();
        }
    }

    private static PulsarClient createPulsarClient(AsyncPulsarProps config) {
        try {
            return PulsarClient.builder()
                    .loadConf(config.getConnectionProperties().buildClientProperties())
                    .build();
        } catch (PulsarClientException e) {
            throw new IllegalStateException("Unable to create Pulsar client", e);
        }
    }


}

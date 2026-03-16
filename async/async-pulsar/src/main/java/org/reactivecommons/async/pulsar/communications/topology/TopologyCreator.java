package org.reactivecommons.async.pulsar.communications.topology;

import org.reactivecommons.async.pulsar.communications.exceptions.TopicNotFoundException;
import reactor.core.publisher.Mono;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;

public class TopologyCreator {
    private final PulsarCustomizations customizations;
    private final Map<String, Boolean> existingTopics;
    private final boolean checkTopics;
    private final Function<List<TopicCustomization>, Mono<Void>> topicProvisioner;

    public TopologyCreator(PulsarCustomizations customizations, boolean checkTopics,
                           Function<List<TopicCustomization>, Mono<Void>> topicProvisioner,
                           Set<String> existingTopics) {
        this.customizations = customizations;
        this.checkTopics = checkTopics;
        this.topicProvisioner = topicProvisioner;
        this.existingTopics = existingTopics.stream()
                .collect(Collectors.toConcurrentMap(topic -> topic, topic -> true));
    }

    public TopologyCreator(PulsarCustomizations customizations, boolean checkTopics,
                           Function<List<TopicCustomization>, Mono<Void>> topicProvisioner) {
        this(customizations, checkTopics, topicProvisioner, new HashSet<>());
    }

    public TopologyCreator(PulsarCustomizations customizations, boolean checkTopics) {
        this(customizations, checkTopics, ignored -> Mono.empty(), new HashSet<>());
    }

    public Map<String, Boolean> getTopics() {
        return new ConcurrentHashMap<>(existingTopics);
    }

    public Mono<Void> createTopics(List<String> topics) {
        List<TopicCustomization> topicsToCreate = topics.stream()
                .map(topic -> customizations.getTopics().getOrDefault(topic, TopicCustomization.builder()
                        .partitions(-1)
                        .replicationFactor((short) -1)
                        .topic(topic)
                        .build()))
                .toList();

        return topicProvisioner.apply(topicsToCreate)
                .doOnSuccess(ignored -> topics.forEach(topic -> existingTopics.put(topic, true)));
    }

    public void checkTopic(String topicName) {
        if (checkTopics && !existingTopics.containsKey(topicName)) {
            throw new TopicNotFoundException("Topic not found: " + topicName + ". Please create it before send a message.");
        }
    }
}

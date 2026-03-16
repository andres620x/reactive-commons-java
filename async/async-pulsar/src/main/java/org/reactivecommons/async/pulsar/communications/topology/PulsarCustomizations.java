package org.reactivecommons.async.pulsar.communications.topology;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.HashMap;
import java.util.Map;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PulsarCustomizations {
    private Map<String, TopicCustomization> topics = new HashMap<>();

    public static PulsarCustomizations withTopic(String topic, TopicCustomization customization) {
        PulsarCustomizations customizations = new PulsarCustomizations();
        customizations.getTopics().put(topic, customization);
        return customizations;
    }

    public PulsarCustomizations addTopic(String topic, TopicCustomization customization) {
        this.getTopics().put(topic, customization);
        return this;
    }
}

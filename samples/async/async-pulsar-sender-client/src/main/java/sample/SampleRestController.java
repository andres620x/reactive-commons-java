package sample;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.jackson.JsonCloudEventData;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.reactivecommons.api.domain.DomainEvent;
import org.reactivecommons.api.domain.DomainEventBus;
import org.reactivecommons.async.commons.converters.json.ObjectMapperSupplier;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import sample.model.Constants;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.UUID;

import static org.springframework.http.MediaType.APPLICATION_JSON_VALUE;

@RestController
@RequiredArgsConstructor
public class SampleRestController {
    private final DomainEventBus domainEventBus;
    private final ObjectMapperSupplier supplier;

    @DeleteMapping(path = "/api/teams/fail", produces = APPLICATION_JSON_VALUE)
    public Mono<DomainEvent<String>> resetData() {
        DomainEvent<String> event = new DomainEvent<>(Constants.DATA_RESET, UUID.randomUUID().toString(), "");
        return Mono.from(domainEventBus.emit(event)).thenReturn(event);
    }

    @DeleteMapping(path = "/api/teams/ok", produces = APPLICATION_JSON_VALUE)
    public Mono<DomainEvent<String>> event() {
        DomainEvent<String> event = new DomainEvent<>("event-name", UUID.randomUUID().toString(), "");
        return Mono.from(domainEventBus.emit(event)).thenReturn(event);
    }

    @DeleteMapping(path = "/api/teams/cloud/event", produces = APPLICATION_JSON_VALUE)
    public Mono<CloudEvent> cloudEvent() {
        SampleEvent eventData = new SampleEvent();
        eventData.setName("Juan");
        eventData.setDescription("A software developer");

        CloudEvent event = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("https://reactive-commons.org/foos"))
                .withType("event-name")
                .withTime(OffsetDateTime.now())
                .withData("application/json", JsonCloudEventData.wrap(supplier.get().valueToTree(eventData)))
                .build();
        return Mono.from(domainEventBus.emit(event)).thenReturn(event);
    }

    @Data
    public static class SampleEvent {
        private String name;
        private String description;
    }
}

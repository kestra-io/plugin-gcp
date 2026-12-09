package io.kestra.plugin.gcp.pubsub;

import java.io.BufferedOutputStream;
import java.io.FileOutputStream;
import java.net.URI;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.cloud.pubsub.v1.MessageReceiver;
import com.google.cloud.pubsub.v1.Subscriber;

import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.kestra.plugin.gcp.pubsub.model.Message;
import io.kestra.plugin.gcp.pubsub.model.SerdeType;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Consume messages from Pub/Sub",
    description = "Pulls messages from a subscription until `maxRecords` or `maxDuration` is reached. Writes messages to a Kestra storage file and acks them."
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: gcp_pubsub_consume
                namespace: company.team

                tasks:
                  - id: consume
                    type: io.kestra.plugin.gcp.pubsub.Consume
                    topic: topic-test
                    maxRecords: 10
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    subscription: my-subscription
                """
        )
    },
    metrics = {
        @Metric(
            name = "records",
            type = Counter.TYPE,
            unit = "records",
            description = "Number of records consumed from the Pub/Sub topic."
        )
    }
)
public class Consume extends AbstractPubSub implements RunnableTask<Consume.Output> {

    @Schema(
        title = "Subscription",
        description = "Subscription name; auto-created when `autoCreateSubscription` is true"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> subscription;

    @Schema(
        title = "Auto-create subscription",
        description = "Create the subscription if missing; default true"
    )
    @Builder.Default
    @PluginProperty(group = "destination")
    private Property<Boolean> autoCreateSubscription = Property.ofValue(true);

    @Schema(
        title = "Max records",
        description = "Stop after this many messages"
    )
    @PluginProperty(group = "advanced")
    private Property<Integer> maxRecords;

    @Schema(
        title = "Max duration",
        description = "Duration limit (ISO-8601); stop when reached"
    )
    @PluginProperty(group = "execution")
    private Property<Duration> maxDuration;

    @Builder.Default
    @NotNull
    @Schema(
        title = "Serde type",
        description = "Serializer/deserializer for message payloads; defaults to STRING"
    )
    @PluginProperty(group = "advanced")
    private Property<SerdeType> serdeType = Property.ofValue(SerdeType.STRING);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<Subscriber> trackedSubscriber = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<CountDownLatch> trackedLatch = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<Logger> trackedLogger = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicBoolean isCancelled = new AtomicBoolean(false);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicBoolean cancelSent = new AtomicBoolean(false);

    protected void trackConsumer(Subscriber subscriber, CountDownLatch latch, Logger logger) {
        this.trackedSubscriber.set(subscriber);
        this.trackedLatch.set(latch);
        this.trackedLogger.set(logger);
    }

    @Override
    public void kill() {
        cancelConsumer();
    }

    @Override
    public void stop() {
        cancelConsumer();
    }

    private void cancelConsumer() {
        this.isCancelled.set(true);

        var subscriber = this.trackedSubscriber.get();
        var latch = this.trackedLatch.get();

        if (subscriber == null && latch == null) {
            return;
        }

        if (this.cancelSent.compareAndSet(false, true)) {
            if (subscriber != null) {
                try {
                    subscriber.stopAsync();
                } catch (Exception e) {
                    var logger = this.trackedLogger.get();
                    if (logger != null) {
                        logger.warn("Failed to stop Pub/Sub subscriber", e);
                    }
                }
            }

            if (latch != null) {
                latch.countDown();
            }
        }
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        if (this.isCancelled.get()) {
            throw new InterruptedException("Task was killed/stopped before execution");
        }

        if (this.maxDuration == null && this.maxRecords == null) {
            throw new IllegalArgumentException("'maxDuration' or 'maxRecords' must be set to avoid an infinite loop");
        }

        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn)) {
            return this.consume(runContext, conn);
        }
    }

    private Output consume(RunContext runContext, GcpConnection conn) throws Exception {
        var subscriptionName = this.createSubscription(
            runContext,
            runContext.render(subscription).as(String.class).orElseThrow(),
            runContext.render(autoCreateSubscription).as(Boolean.class).orElseThrow(),
            conn
        );
        var total = new AtomicInteger();
        var started = ZonedDateTime.now();
        var tempFile = runContext.workingDir().createTempFile(".ion").toFile();

        try (var outputFile = new BufferedOutputStream(new FileOutputStream(tempFile))) {
            AtomicReference<Exception> threadException = new AtomicReference<>();
            var latch = new CountDownLatch(1);
            MessageReceiver receiver = (message, consumer) ->
            {
                try {
                    FileSerde.write(outputFile, Message.of(message, runContext.render(serdeType).as(SerdeType.class).orElseThrow()));
                    total.getAndIncrement();
                    consumer.ack();
                    if (this.ended(total, started, runContext)) {
                        latch.countDown();
                    }
                } catch (Exception e) {
                    threadException.set(e);
                    consumer.nack();
                    latch.countDown();
                }
            };
            var subscriberBuilder = Subscriber.newBuilder(subscriptionName, receiver)
                .setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()));
            applySubscriberProxy(subscriberBuilder, conn);
            var subscriber = subscriberBuilder.build();

            this.trackConsumer(subscriber, latch, runContext.logger());

            if (this.isCancelled.get()) {
                cancelConsumer();
                throw new InterruptedException("Pub/Sub consume was cancelled because the task was killed or stopped");
            }

            subscriber.startAsync().awaitRunning();

            var maxDuration = runContext.render(this.maxDuration).as(Duration.class);
            try {
                if (maxDuration.isPresent()) {
                    latch.await(maxDuration.get().toMillis(), TimeUnit.MILLISECONDS);
                } else {
                    latch.await();
                }
            } catch (InterruptedException e) {
                cancelConsumer();
                throw e;
            }

            try {
                subscriber.stopAsync().awaitTerminated();
            } catch (Exception e) {
                runContext.logger().warn("Failed waiting for Pub/Sub subscriber to terminate", e);
            }

            if (this.isCancelled.get()) {
                throw new InterruptedException("Pub/Sub consume was cancelled because the task was killed or stopped");
            }

            if (threadException.get() != null) {
                throw threadException.get();
            }

            runContext.metric(Counter.of("records", total.get(), "topic", runContext.render(this.getTopic()).as(String.class).orElseThrow()));
            outputFile.flush();
        }
        return Output.builder()
            .uri(runContext.storage().putFile(tempFile))
            .count(total.get())
            .build();
    }

    private boolean ended(AtomicInteger count, ZonedDateTime start, RunContext runContext) throws IllegalVariableEvaluationException {
        var max = runContext.render(this.maxRecords).as(Integer.class);
        if (max.isPresent() && count.get() >= max.get()) {
            return true;
        }

        var duration = runContext.render(this.maxDuration).as(Duration.class);
        return duration.isPresent() && ZonedDateTime.now().toEpochSecond() > start.plus(duration.get()).toEpochSecond();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Consumed message count"
        )
        private final Integer count;
        @Schema(
            title = "Messages file URI",
            description = "Kestra storage URI of the file containing consumed messages"
        )
        private final URI uri;
    }
}

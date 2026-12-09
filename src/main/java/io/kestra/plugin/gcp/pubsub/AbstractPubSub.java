package io.kestra.plugin.gcp.pubsub;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.stream.StreamSupport;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.cloud.pubsub.v1.Publisher;
import com.google.cloud.pubsub.v1.Subscriber;
import com.google.cloud.pubsub.v1.SubscriptionAdminClient;
import com.google.cloud.pubsub.v1.SubscriptionAdminSettings;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.cloud.pubsub.v1.stub.SubscriberStubSettings;
import com.google.pubsub.v1.*;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractPubSub extends AbstractTask implements PubSubConnectionInterface {
    @NotNull
    @Schema(
        title = "Topic name",
        description = "Pub/Sub topic ID (without project prefix)"
    )
    @PluginProperty(group = "main")
    private Property<String> topic;

    Publisher createPublisher(PublisherOptions options) throws IOException, IllegalVariableEvaluationException {
        RunContext runContext = options.getRunContext();
        // Resolve credentials first: it backfills the inferred projectId, which the TopicName below reads.
        var conn = this.gcpConnection(runContext);
        TopicName topicName = TopicName.of(runContext.render(projectId).as(String.class).orElse(null), runContext.render(topic).as(String.class).orElseThrow());

        Publisher.Builder builder = Publisher.newBuilder(topicName)
            .setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()))
            .setHeaderProvider(() -> Map.of("user-agent", "Kestra/" + runContext.version()));

        if (GcpClientProxy.hasProxy(conn)) {
            builder.setChannelProvider(GcpClientProxy.grpc(TopicAdminSettings.defaultTransportChannelProvider(), conn));
        }

        if (options.isEnableMessageOrdering()) {
            builder.setEnableMessageOrdering(true);
        }

        return builder.build();
    }

    // Mirrors the Subscriber's own default channel (20 MB inbound messages) so enabling the proxy changes nothing else.
    static void applySubscriberProxy(Subscriber.Builder builder, GcpConnection conn) {
        if (GcpClientProxy.hasProxy(conn)) {
            var base = SubscriberStubSettings.defaultGrpcTransportProviderBuilder()
                .setMaxInboundMessageSize(20 * 1024 * 1024)
                .build();
            builder.setChannelProvider(GcpClientProxy.grpc(base, conn));
        }
    }

    public ProjectSubscriptionName createSubscription(RunContext runContext, String subscription, boolean autoCreateSubscription) throws IOException, IllegalVariableEvaluationException {
        // Resolve credentials first: it backfills the inferred projectId read by the names below.
        var conn = this.gcpConnection(runContext);
        TopicName topicName = TopicName.of(runContext.render(projectId).as(String.class).orElse(null), runContext.render(topic).as(String.class).orElseThrow());
        ProjectSubscriptionName subscriptionName = ProjectSubscriptionName.of(runContext.render(projectId).as(String.class).orElse(null), runContext.render(subscription));

        if (autoCreateSubscription) {
            var subscriptionAdminSettings = GcpClientProxy.applyGrpc(SubscriptionAdminSettings.newBuilder(), conn)
                .setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()))
                .setHeaderProvider(() -> Map.of("user-agent", "Kestra/" + runContext.version()))
                .build();

            // List all existing subscriptions and create the subscription if needed
            try (SubscriptionAdminClient subscriptionAdminClient = SubscriptionAdminClient.create(subscriptionAdminSettings)) {
                Iterable<Subscription> subscriptions = subscriptionAdminClient.listSubscriptions(ProjectName.of(runContext.render(projectId).as(String.class).orElse(null)))
                    .iterateAll();
                Optional<Subscription> existing = StreamSupport.stream(subscriptions.spliterator(), false)
                    .filter(sub -> sub.getName().equals(subscriptionName.toString()))
                    .findFirst();
                if (existing.isEmpty()) {
                    subscriptionAdminClient.createSubscription(subscriptionName, topicName, PushConfig.getDefaultInstance(), 0);
                }
            }
        }

        return subscriptionName;
    }

    @Getter
    @Builder
    public static class PublisherOptions {
        @NonNull
        private final RunContext runContext;

        @Builder.Default
        private final boolean enableMessageOrdering = false;
    }
}

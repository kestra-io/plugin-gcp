package io.kestra.plugin.gcp.firestore;

import java.io.IOException;
import java.util.Map;

import com.google.cloud.firestore.CollectionReference;
import com.google.cloud.firestore.Firestore;
import com.google.cloud.firestore.FirestoreOpenTelemetryOptions;
import com.google.cloud.firestore.FirestoreOptions;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractFirestore extends AbstractTask {
    @Schema(
        title = "Collection path",
        description = "Target collection name or path"
    )
    @PluginProperty(group = "advanced")
    protected Property<String> collection;

    @Schema(
        title = "Database ID",
        description = "Defaults to `(default)` if not provided"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    protected Property<String> databaseId = Property.ofValue("(default)");

    @Builder.Default
    @Schema(
        title = "Whether OpenTelemetry tracing is enabled",
        description = "When enabled, the underlying SDK will send OpenTelemetry traces to the configured collector, see https://kestra.io/docs/administrator-guide/open-telemetry for more information on how to configure a collector."
    )
    @PluginProperty(group = "advanced")
    protected Property<Boolean> enableOpenTelemetryTracing = Property.ofValue(true);

    Firestore connection(RunContext runContext, GcpConnection conn) throws IllegalVariableEvaluationException, IOException {
        boolean rEnableOpenTelemetryTracing = runContext.render(enableOpenTelemetryTracing).as(Boolean.class).orElse(true);
        var openTelemetryOption = rEnableOpenTelemetryTracing ?
            FirestoreOpenTelemetryOptions.newBuilder().setOpenTelemetry(runContext.traces().getOpenTelemetry()).build() :
            FirestoreOpenTelemetryOptions.newBuilder().build();
        var options = FirestoreOptions.newBuilder()
            .setCredentials(conn.credentials())
            .setProjectId(runContext.render(projectId).as(String.class).orElse(null))
            .setDatabaseId(runContext.render(databaseId).as(String.class).orElse("(default)"))
            .setHeaderProvider(() -> Map.of("user-agent", "Kestra/" + runContext.version()))
            .setOpenTelemetryOptions(openTelemetryOption);
        if (GcpClientProxy.hasProxy(conn)) {
            options.setChannelProvider(GcpClientProxy.grpc(FirestoreOptions.getDefaultTransportChannelProviderBuilder().build(), conn));
        }
        return options.build().getService();
    }

    CollectionReference collection(RunContext runContext, Firestore firestore) throws IllegalVariableEvaluationException {
        return firestore.collection(runContext.render(collection).as(String.class).orElse(null));
    }
}

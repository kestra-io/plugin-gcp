package io.kestra.plugin.gcp.bigtable;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClient;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminSettings;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.BigtableDataSettings;
import com.google.cloud.bigtable.data.v2.stub.EnhancedBigtableStubSettings;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.CredentialService;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
import io.kestra.plugin.gcp.shared.GcpInterface;

import io.grpc.ManagedChannelBuilder;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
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
public abstract class AbstractBigtable extends Task implements GcpInterface {

    @NotNull
    @Schema(title = "The GCP project ID")
    @PluginProperty(group = "connection")
    protected Property<String> projectId;

    @Schema(title = "The GCP service account")
    @PluginProperty(secret = true, group = "connection")
    protected Property<String> serviceAccount;

    @Schema(title = "The GCP service account to impersonate")
    @PluginProperty(secret = true, group = "connection")
    protected Property<String> impersonatedServiceAccount;

    @Schema(title = "The GCP scopes to be used")
    @PluginProperty(group = "connection")
    protected Property<List<String>> scopes;

    @Schema(title = GcpClientProxy.PROXY_TITLE, description = GcpClientProxy.PROXY_DESCRIPTION)
    @PluginProperty(group = "connection")
    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    protected ProxyConfiguration proxy;

    @NotNull
    @Schema(title = "The Bigtable instance ID", description = "An instance is a container for your tables within a given GCP project.")
    @PluginProperty(group = "connection")
    protected Property<String> instanceId;

    @Schema(
        title = "Bigtable emulator host (`host:port`), for local testing only", description = "When set, the task connects to a local Bigtable emulator instead of the real "
            +
            "Bigtable service, using plaintext transport and no credentials. Not intended for production use."
    )
    @PluginProperty(group = "advanced")
    protected Property<String> emulatorHost;

    // Null with the emulator, which needs no credentials. Close the proxy factory with GcpClientProxy.scope.
    protected GcpConnection connection(RunContext runContext) throws IllegalVariableEvaluationException, IOException {
        return runContext.render(this.emulatorHost).as(String.class).isPresent() ? null : CredentialService.connection(runContext, this);
    }

    protected BigtableDataClient dataClient(RunContext runContext, GcpConnection conn)
        throws IllegalVariableEvaluationException, IOException {
        return BigtableDataClient.create(dataSettings(runContext, conn));
    }

    BigtableDataSettings dataSettings(RunContext runContext, GcpConnection conn)
        throws IllegalVariableEvaluationException {
        String rProjectId = runContext.render(this.projectId).as(String.class)
            .orElseThrow(() -> new IllegalVariableEvaluationException("Missing required projectId"));
        String rInstanceId = runContext.render(this.instanceId).as(String.class)
            .orElseThrow(() -> new IllegalVariableEvaluationException("Missing required instanceId"));
        Optional<String> rEmulatorHost = runContext.render(this.emulatorHost).as(String.class);

        var settingsBuilder = BigtableDataSettings.newBuilder()
            .setProjectId(rProjectId)
            .setInstanceId(rInstanceId);

        if (rEmulatorHost.isPresent()) {
            settingsBuilder.setCredentialsProvider(NoCredentialsProvider.create());
            settingsBuilder.stubSettings()
                .setEndpoint(rEmulatorHost.get())
                .setTransportChannelProvider(emulatorTransportChannelProvider(rEmulatorHost.get()));
        } else {
            settingsBuilder.setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()));
            var stub = settingsBuilder.stubSettings();
            stub.setTransportChannelProvider(GcpClientProxy.grpc(stub.getTransportChannelProvider(), conn));
            // The data client re-enables DirectPath on its own unless it is forced off, which would bypass the proxy.
            if (GcpClientProxy.hasProxy(conn)) {
                stub.setDirectPathConfig(EnhancedBigtableStubSettings.DirectPathConfig.FORCED_OFF);
            }
        }

        return settingsBuilder.build();
    }

    protected BigtableTableAdminClient adminClient(RunContext runContext, GcpConnection conn)
        throws IllegalVariableEvaluationException, IOException {
        String rProjectId = runContext.render(this.projectId).as(String.class)
            .orElseThrow(() -> new IllegalVariableEvaluationException("Missing required projectId"));
        String rInstanceId = runContext.render(this.instanceId).as(String.class)
            .orElseThrow(() -> new IllegalVariableEvaluationException("Missing required instanceId"));
        Optional<String> rEmulatorHost = runContext.render(this.emulatorHost).as(String.class);

        var settingsBuilder = BigtableTableAdminSettings.newBuilder()
            .setProjectId(rProjectId)
            .setInstanceId(rInstanceId);

        if (rEmulatorHost.isPresent()) {
            settingsBuilder.setCredentialsProvider(NoCredentialsProvider.create());
            settingsBuilder.stubSettings()
                .setEndpoint(rEmulatorHost.get())
                .setTransportChannelProvider(emulatorTransportChannelProvider(rEmulatorHost.get()));
        } else {
            settingsBuilder.setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()));
            var stub = settingsBuilder.stubSettings();
            stub.setTransportChannelProvider(GcpClientProxy.grpc(stub.getTransportChannelProvider(), conn));
        }

        return BigtableTableAdminClient.create(settingsBuilder.build());
    }

    private static com.google.api.gax.rpc.TransportChannelProvider emulatorTransportChannelProvider(
        String emulatorHost) {
        return com.google.api.gax.grpc.InstantiatingGrpcChannelProvider.newBuilder()
            .setEndpoint(emulatorHost)
            .setChannelConfigurator(builder -> ((ManagedChannelBuilder<?>) builder).usePlaintext())
            .build();
    }
}

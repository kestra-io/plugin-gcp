package io.kestra.plugin.gcp.dataform;

import java.io.IOException;
import java.util.Map;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.cloud.dataform.v1.DataformClient;
import com.google.cloud.dataform.v1.DataformSettings;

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
public abstract class AbstractDataForm extends AbstractTask {
    @Schema(
        title = "Dataform location",
        description = "GCP region of the Dataform repository",
        example = "us-central1"
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> location;

    @Schema(
        title = "Repository ID",
        description = "Repository name (not full path); used to build projects/{projectId}/locations/{location}/repositories/{repositoryId}"
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> repositoryId;

    protected DataformClient dataformClient(RunContext runContext, GcpConnection conn) throws Exception {
        return createClient(runContext, conn);
    }

    /**
     * Creates a DataformClient with the current run context credentials.
     */
    protected DataformClient createClient(RunContext runContext, GcpConnection conn)
        throws IOException, IllegalVariableEvaluationException {

        var settings = GcpClientProxy.applyGrpc(DataformSettings.newBuilder(), conn)
            .setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()))
            .setHeaderProvider(() -> Map.of("user-agent", "Kestra/" + runContext.version()))
            .build();

        return DataformClient.create(settings);
    }

    protected String buildRepositoryPath(RunContext runContext) throws IllegalVariableEvaluationException {
        return String.format(
            "projects/%s/locations/%s/repositories/%s",
            runContext.render(this.projectId).as(String.class).orElse(null),
            runContext.render(this.location).as(String.class).orElseThrow(),
            runContext.render(this.repositoryId).as(String.class).orElseThrow()
        );
    }
}

package io.kestra.plugin.gcp.dataproc.clusters;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.longrunning.OperationFuture;
import com.google.cloud.dataproc.v1.ClusterControllerClient;
import com.google.cloud.dataproc.v1.ClusterControllerSettings;
import com.google.cloud.dataproc.v1.ClusterOperationMetadata;
import com.google.cloud.dataproc.v1.DeleteClusterRequest;
import com.google.protobuf.Empty;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.tasks.Output;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.AbstractTask;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotBlank;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Delete a Dataproc cluster",
    description = "Deletes the specified cluster in a region using project credentials; waits for the delete operation to finish."
)
@Plugin(
    examples = @Example(
        title = "Deletes a cluster from Google Cloud Dataproc",
        full = true,
        code = """
            id: gcp_dataproc_cluster_delete
            namespace: company.team

            tasks:
              - id: cluster_delete
                type: io.kestra.plugin.gcp.dataproc.clusters.Delete
                clusterName: YOUR_CLUSTER_NAME
                region: YOUR_REGION
            """
    )
)
public class Delete extends AbstractTask implements RunnableTask<Delete.Output> {

    public static final String DATAPROC_GOOGLEAPIS = "-dataproc.googleapis.com:443";

    @Schema(
        title = "Cluster name"
    )
    @NotBlank
    @PluginProperty(dynamic = true, group = "main")
    private String clusterName;

    @Schema(
        title = "Region",
        description = "Dataproc region endpoint (e.g., europe-west3)"
    )
    @NotBlank
    @PluginProperty(dynamic = true, group = "main")
    private String region;

    @Override
    public Output run(RunContext runContext) throws Exception {
        String region = runContext.render(this.region);
        String clusterName = runContext.render(this.clusterName);

        var conn = this.gcpConnection(runContext);
        ClusterControllerSettings settings = GcpClientProxy.applyGrpc(ClusterControllerSettings.newBuilder(), conn)
            .setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()))
            .setEndpoint(region + DATAPROC_GOOGLEAPIS)
            .build();

        try (ClusterControllerClient client = ClusterControllerClient.create(settings)) {
            DeleteClusterRequest request = DeleteClusterRequest.newBuilder()
                .setProjectId(runContext.render(this.projectId).as(String.class).orElse(null))
                .setRegion(region)
                .setClusterName(clusterName)
                .build();

            OperationFuture<Empty, ClusterOperationMetadata> clusterAsync = client.deleteClusterAsync(request);
            clusterAsync.get();
            ClusterOperationMetadata metadata = clusterAsync.getMetadata().get();

            if (metadata == null) {
                return Output.builder()
                    .clusterName(this.clusterName)
                    .deleted(true)
                    .build();
            }

            return Output.builder()
                .clusterName(metadata.getClusterName())
                .deleted(metadata.getStatus().getInnerState().equalsIgnoreCase("DONE"))
                .build();
        }
    }

    @Getter
    @Builder
    public static class Output implements io.kestra.core.models.tasks.Output {

        @Schema(
            title = "Cluster name"
        )
        private String clusterName;

        @Schema(
            title = "Deletion succeeded"
        )
        private boolean deleted;

    }

}

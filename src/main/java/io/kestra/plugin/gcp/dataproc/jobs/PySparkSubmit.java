package io.kestra.plugin.gcp.dataproc.jobs;

import java.util.List;

import com.google.cloud.dataproc.v1.Job;
import com.google.cloud.dataproc.v1.PySparkJob;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode(callSuper = true)
@Getter
@NoArgsConstructor
@Schema(
    title = "Submit a PySpark job to an existing Dataproc cluster",
    description = """
        Submits a PySpark job to an existing Google Cloud Dataproc cluster via `JobControllerClient` and polls until completion.
        Use `io.kestra.plugin.gcp.dataproc.jobs.PySparkSubmit` for existing or ephemeral clusters; use `io.kestra.plugin.gcp.dataproc.batches.PySparkSubmit` for Dataproc Serverless."""
)
@Plugin(
    examples = {
        @Example(
            title = "Submit a PySpark job to an existing Dataproc cluster",
            full = true,
            code = """
                id: gcp_dataproc_pyspark_cluster_job
                namespace: company.team
                tasks:
                  - id: submit_pyspark
                    type: io.kestra.plugin.gcp.dataproc.jobs.PySparkSubmit
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    region: us-central1
                    clusterName: analytics-prod-cluster
                    mainPythonFileUri: "gs://my-pipeline-bucket/scripts/etl_job.py"
                    args:
                      - "--date"
                      - "{{ execution.startDate }}"
                """
        ),
        @Example(
            title = "Full ephemeral Dataproc cluster lifecycle (Create -> Run PySpark -> Delete)",
            full = true,
            code = """
                id: gcp_ephemeral_dataproc_pipeline
                namespace: company.team
                tasks:
                  - id: create_cluster
                    type: io.kestra.plugin.gcp.dataproc.clusters.Create
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    region: us-central1
                    clusterName: "ephemeral-{{ execution.id }}"
                    masterMachineType: n1-standard-4
                    workerMachineType: n1-standard-4
                    workers: 2

                  - id: run_pyspark_job
                    type: io.kestra.plugin.gcp.dataproc.jobs.PySparkSubmit
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    region: us-central1
                    clusterName: "{{ outputs.create_cluster.clusterName }}"
                    mainPythonFileUri: "gs://my-pipeline-bucket/scripts/etl_job.py"
                    args:
                      - "--date"
                      - "{{ execution.startDate }}"

                  - id: delete_cluster
                    type: io.kestra.plugin.gcp.dataproc.clusters.Delete
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    region: us-central1
                    clusterName: "{{ outputs.create_cluster.clusterName }}"
                """
        )
    }
)
public class PySparkSubmit extends AbstractJob {
    @Schema(
        title = "Main Python file URI",
        description = """
            HCFS URI of the main Python file to use as the driver (`gs://`, `hdfs://`, or `file://`)."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> mainPythonFileUri;

    @Schema(
        title = "Python file URIs",
        description = """
            HCFS URIs of Python files (`.py`, `.zip`, `.egg`) to place on the `PYTHONPATH` of the driver and executors."""
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> pythonFileUris;

    @Override
    protected void buildJob(Job.Builder builder, RunContext runContext) throws IllegalVariableEvaluationException {
        var pySparkBuilder = PySparkJob.newBuilder()
            .setMainPythonFileUri(
                runContext.render(this.mainPythonFileUri).as(String.class)
                    .orElseThrow(() -> new IllegalArgumentException("Property 'mainPythonFileUri' is required to submit a PySpark job."))
            );

        var rPythonFileUris = runContext.render(this.pythonFileUris).asList(String.class);
        if (!rPythonFileUris.isEmpty()) {
            pySparkBuilder.addAllPythonFileUris(rPythonFileUris);
        }

        var rJarFileUris = runContext.render(this.jarFileUris).asList(String.class);
        if (!rJarFileUris.isEmpty()) {
            pySparkBuilder.addAllJarFileUris(rJarFileUris);
        }

        var rFileUris = runContext.render(this.fileUris).asList(String.class);
        if (!rFileUris.isEmpty()) {
            pySparkBuilder.addAllFileUris(rFileUris);
        }

        var rArchiveUris = runContext.render(this.archiveUris).asList(String.class);
        if (!rArchiveUris.isEmpty()) {
            pySparkBuilder.addAllArchiveUris(rArchiveUris);
        }

        var rArgs = runContext.render(this.args).asList(String.class);
        if (!rArgs.isEmpty()) {
            pySparkBuilder.addAllArgs(rArgs);
        }

        var rProperties = runContext.render(this.properties).asMap(String.class, String.class);
        if (!rProperties.isEmpty()) {
            pySparkBuilder.putAllProperties(rProperties);
        }

        builder.setPysparkJob(pySparkBuilder.build());
    }
}

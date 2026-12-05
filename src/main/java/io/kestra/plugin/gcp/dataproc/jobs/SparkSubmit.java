package io.kestra.plugin.gcp.dataproc.jobs;

import com.google.cloud.dataproc.v1.Job;
import com.google.cloud.dataproc.v1.SparkJob;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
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
    title = "Submit a Spark job to an existing Dataproc cluster",
    description = """
        Submits a Spark JAR job to an existing Google Cloud Dataproc cluster via `JobControllerClient` and polls until completion.
        Use `io.kestra.plugin.gcp.dataproc.jobs.SparkSubmit` for existing or ephemeral clusters; use `io.kestra.plugin.gcp.dataproc.batches.SparkSubmit` for Dataproc Serverless."""
)
@Plugin(
    examples = @Example(
        title = "Submit a Spark JAR job to an existing Dataproc cluster",
        full = true,
        code = """
            id: gcp_dataproc_spark_cluster_job
            namespace: company.team
            tasks:
              - id: submit_spark
                type: io.kestra.plugin.gcp.dataproc.jobs.SparkSubmit
                projectId: "{{ secret('GCP_PROJECT_ID') }}"
                region: us-central1
                clusterName: analytics-prod-cluster
                mainClass: org.apache.spark.examples.SparkPi
                jarFileUris:
                  - "gs://spark-jobs-kestra/spark-examples.jar"
                args:
                  - "1000"
                properties:
                  spark.executor.memory: "4g"
                  spark.driver.memory: "2g"
            """
    )
)
public class SparkSubmit extends AbstractJob {
    @Schema(
        title = "Driver main class",
        description = """
            Fully qualified name of the driver main class. Mutually exclusive with `mainJarFileUri`; include the JAR containing this class in `jarFileUris`."""
    )
    @PluginProperty(group = "main")
    private Property<String> mainClass;

    @Schema(
        title = "Main JAR file URI",
        description = """
            HCFS URI of the JAR file containing the main class (`gs://`, `hdfs://`, or `file://`). Mutually exclusive with `mainClass`."""
    )
    @PluginProperty(group = "main")
    private Property<String> mainJarFileUri;

    @Override
    protected void buildJob(Job.Builder builder, RunContext runContext) throws IllegalVariableEvaluationException {
        var sparkBuilder = SparkJob.newBuilder();

        var rMainClass = runContext.render(this.mainClass).as(String.class).orElse(null);
        var rMainJarFileUri = runContext.render(this.mainJarFileUri).as(String.class).orElse(null);

        boolean hasMainClass = rMainClass != null && !rMainClass.isBlank();
        boolean hasMainJar = rMainJarFileUri != null && !rMainJarFileUri.isBlank();

        if (hasMainClass && hasMainJar) {
            throw new IllegalArgumentException(
                "Properties 'mainClass' and 'mainJarFileUri' are mutually exclusive in Dataproc SparkJob. "
                    + "Provide 'mainClass' with 'jarFileUris', or provide 'mainJarFileUri' alone."
            );
        }
        if (!hasMainClass && !hasMainJar) {
            throw new IllegalArgumentException(
                "Either 'mainClass' or 'mainJarFileUri' must be provided to submit a Dataproc Spark job."
            );
        }

        if (hasMainClass) {
            sparkBuilder.setMainClass(rMainClass);
        } else {
            sparkBuilder.setMainJarFileUri(rMainJarFileUri);
        }

        var rJarFileUris = runContext.render(this.jarFileUris).asList(String.class);
        if (!rJarFileUris.isEmpty()) {
            sparkBuilder.addAllJarFileUris(rJarFileUris);
        }

        var rFileUris = runContext.render(this.fileUris).asList(String.class);
        if (!rFileUris.isEmpty()) {
            sparkBuilder.addAllFileUris(rFileUris);
        }

        var rArchiveUris = runContext.render(this.archiveUris).asList(String.class);
        if (!rArchiveUris.isEmpty()) {
            sparkBuilder.addAllArchiveUris(rArchiveUris);
        }

        var rArgs = runContext.render(this.args).asList(String.class);
        if (!rArgs.isEmpty()) {
            sparkBuilder.addAllArgs(rArgs);
        }

        var rProperties = runContext.render(this.properties).asMap(String.class, String.class);
        if (!rProperties.isEmpty()) {
            sparkBuilder.putAllProperties(rProperties);
        }

        builder.setSparkJob(sparkBuilder.build());
    }
}

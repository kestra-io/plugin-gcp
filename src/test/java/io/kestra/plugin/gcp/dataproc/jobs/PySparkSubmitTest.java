package io.kestra.plugin.gcp.dataproc.jobs;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.dataproc.v1.Job;
import com.google.cloud.dataproc.v1.JobControllerClient;
import com.google.cloud.dataproc.v1.JobControllerSettings;
import com.google.cloud.dataproc.v1.JobReference;
import com.google.cloud.dataproc.v1.JobStatus;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class PySparkSubmitTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static GcpConnection connection() {
        return new GcpConnection(mock(GoogleCredentials.class), Property.ofValue("my-project"));
    }

    @Test
    void shouldSubmitPySparkJobAndPollToDone() throws Exception {
        var client = mock(JobControllerClient.class);
        var submittedJobCapture = new AtomicReference<Job>();

        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenAnswer(invocation ->
            {
                submittedJobCapture.set(invocation.getArgument(2));
                return Job.newBuilder()
                    .setReference(JobReference.newBuilder().setJobId("pyspark-job-1").build())
                    .setStatus(JobStatus.newBuilder().setState(JobStatus.State.PENDING).build())
                    .build();
            });

        when(client.getJob("my-project", "us-central1", "pyspark-job-1"))
            .thenReturn(
                Job.newBuilder()
                    .setReference(JobReference.newBuilder().setJobId("pyspark-job-1").build())
                    .setStatus(JobStatus.newBuilder().setState(JobStatus.State.DONE).build())
                    .setDriverOutputResourceUri("gs://dataproc-bucket/pyspark.000000000")
                    .build()
            );

        var task = spy(
            PySparkSubmit.builder()
                .id(IdUtils.create())
                .type(PySparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofExpression("{{ inputs.cluster }}"))
                .mainPythonFileUri(Property.ofExpression("gs://{{ inputs.bucket }}/etl.py"))
                .pythonFileUris(Property.ofValue(List.of("gs://bucket/helpers.zip")))
                .jarFileUris(Property.ofValue(List.of("gs://bucket/connector.jar")))
                .fileUris(Property.ofValue(List.of("gs://bucket/settings.yaml")))
                .archiveUris(Property.ofValue(List.of("gs://bucket/data.tgz")))
                .args(Property.ofValue(List.of("--date", "2026-12-05")))
                .properties(Property.ofValue(Map.of("spark.executor.instances", "4")))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        doReturn(client).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(
            runContextFactory,
            task,
            Map.of("cluster", "analytics-prod", "bucket", "pipeline-bucket")
        );
        var output = task.run(runContext);

        assertThat(output.getJobId(), is("pyspark-job-1"));
        assertThat(output.getDriverOutputResourceUri(), is("gs://dataproc-bucket/pyspark.000000000"));

        var sentJob = submittedJobCapture.get();
        assertThat(sentJob.getPlacement().getClusterName(), is("analytics-prod"));
        assertThat(sentJob.getPysparkJob().getMainPythonFileUri(), is("gs://pipeline-bucket/etl.py"));
        assertThat(sentJob.getPysparkJob().getPythonFileUrisList(), is(List.of("gs://bucket/helpers.zip")));
        assertThat(sentJob.getPysparkJob().getJarFileUrisList(), is(List.of("gs://bucket/connector.jar")));
        assertThat(sentJob.getPysparkJob().getFileUrisList(), is(List.of("gs://bucket/settings.yaml")));
        assertThat(sentJob.getPysparkJob().getArchiveUrisList(), is(List.of("gs://bucket/data.tgz")));
        assertThat(sentJob.getPysparkJob().getArgsList(), is(List.of("--date", "2026-12-05")));
        assertThat(sentJob.getPysparkJob().getPropertiesMap(), is(Map.of("spark.executor.instances", "4")));

        verify(client).close();
    }
}

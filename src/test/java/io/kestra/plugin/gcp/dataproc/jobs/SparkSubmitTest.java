package io.kestra.plugin.gcp.dataproc.jobs;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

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
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@KestraTest
class SparkSubmitTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static GcpConnection connection() {
        return new GcpConnection(mock(GoogleCredentials.class), Property.ofValue("my-project"));
    }

    @Test
    void shouldSubmitSparkJobWithMainClassAndPollToDone() throws Exception {
        var client = mock(JobControllerClient.class);
        var submittedJobCapture = new AtomicReference<Job>();

        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenAnswer(invocation ->
            {
                submittedJobCapture.set(invocation.getArgument(2));
                return jobWithState("custom-job-1", JobStatus.State.PENDING, null, null);
            });

        var pollCount = new AtomicInteger(0);
        when(client.getJob("my-project", "us-central1", "custom-job-1"))
            .thenAnswer(invocation ->
            {
                if (pollCount.incrementAndGet() == 1) {
                    return jobWithState("custom-job-1", JobStatus.State.RUNNING, null, null);
                }
                return jobWithState("custom-job-1", JobStatus.State.DONE, null, "gs://dataproc-bucket/driveroutput.000000000");
            });

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofValue("analytics-cluster"))
                .jobId(Property.ofValue("custom-job-1"))
                .mainClass(Property.ofValue("org.apache.spark.examples.SparkPi"))
                .jarFileUris(Property.ofValue(List.of("gs://bucket/spark-examples.jar")))
                .fileUris(Property.ofValue(List.of("gs://bucket/config.json")))
                .archiveUris(Property.ofValue(List.of("gs://bucket/archive.zip")))
                .args(Property.ofValue(List.of("1000")))
                .properties(Property.ofValue(Map.of("spark.executor.memory", "4g")))
                .labels(Property.ofValue(Map.of("env", "prod")))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .maxDuration(Property.ofValue(Duration.ofSeconds(5)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        doReturn(client).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var output = task.run(runContext);

        assertThat(output.getJobId(), is("custom-job-1"));
        assertThat(output.getDriverOutputResourceUri(), is("gs://dataproc-bucket/driveroutput.000000000"));

        var sentJob = submittedJobCapture.get();
        assertThat(sentJob.getPlacement().getClusterName(), is("analytics-cluster"));
        assertThat(sentJob.getReference().getJobId(), is("custom-job-1"));
        assertThat(sentJob.getReference().getProjectId(), is("my-project"));
        assertThat(sentJob.getLabelsMap(), is(Map.of("env", "prod")));
        assertThat(sentJob.getSparkJob().getMainClass(), is("org.apache.spark.examples.SparkPi"));
        assertThat(sentJob.getSparkJob().getJarFileUrisList(), is(List.of("gs://bucket/spark-examples.jar")));
        assertThat(sentJob.getSparkJob().getFileUrisList(), is(List.of("gs://bucket/config.json")));
        assertThat(sentJob.getSparkJob().getArchiveUrisList(), is(List.of("gs://bucket/archive.zip")));
        assertThat(sentJob.getSparkJob().getArgsList(), is(List.of("1000")));
        assertThat(sentJob.getSparkJob().getPropertiesMap(), is(Map.of("spark.executor.memory", "4g")));

        verify(client).close();
    }

    @Test
    void shouldSubmitSparkJobWithMainJarFileUri() throws Exception {
        var client = mock(JobControllerClient.class);
        var submittedJobCapture = new AtomicReference<Job>();

        when(client.submitJob(eq("my-project"), eq("europe-west3"), any(Job.class)))
            .thenAnswer(invocation ->
            {
                submittedJobCapture.set(invocation.getArgument(2));
                return jobWithState("generated-id-123", JobStatus.State.PENDING, null, null);
            });
        when(client.getJob("my-project", "europe-west3", "generated-id-123"))
            .thenReturn(jobWithState("generated-id-123", JobStatus.State.DONE, null, null));

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("europe-west3"))
                .clusterName(Property.ofValue("etl-cluster"))
                .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("europe-west3"), any());
        doReturn(client).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var output = task.run(runContext);

        assertThat(output.getJobId(), is("generated-id-123"));
        assertThat(output.getDriverOutputResourceUri(), nullValue());
        assertThat(submittedJobCapture.get().getSparkJob().getMainJarFileUri(), is("gs://bucket/app.jar"));
    }

    @Test
    void shouldRejectBothMainClassAndMainJarFileUri() {
        var task = SparkSubmit.builder()
            .id(IdUtils.create())
            .type(SparkSubmit.class.getName())
            .projectId(Property.ofValue("my-project"))
            .region(Property.ofValue("us-central1"))
            .clusterName(Property.ofValue("etl-cluster"))
            .mainClass(Property.ofValue("com.example.Main"))
            .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("mutually exclusive"));
    }

    @Test
    void shouldRejectMissingMainClassAndMainJarFileUri() {
        var task = SparkSubmit.builder()
            .id(IdUtils.create())
            .type(SparkSubmit.class.getName())
            .projectId(Property.ofValue("my-project"))
            .region(Property.ofValue("us-central1"))
            .clusterName(Property.ofValue("etl-cluster"))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("Either 'mainClass' or 'mainJarFileUri' must be provided"));
    }

    @Test
    void shouldThrowIllegalStateExceptionWhenJobEndsInError() throws Exception {
        var client = mock(JobControllerClient.class);

        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenReturn(jobWithState("failed-job-1", JobStatus.State.PENDING, null, null));
        when(client.getJob("my-project", "us-central1", "failed-job-1"))
            .thenReturn(jobWithState("failed-job-1", JobStatus.State.ERROR, "ClassNotFoundException: com.example.Missing", null));

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofValue("etl-cluster"))
                .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        doReturn(client).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalStateException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("failed-job-1"));
        assertThat(exception.getMessage(), containsString("ClassNotFoundException: com.example.Missing"));
    }

    @Test
    void shouldThrowIllegalStateExceptionWhenJobIsCancelled() throws Exception {
        var client = mock(JobControllerClient.class);

        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenReturn(jobWithState("cancelled-job-1", JobStatus.State.PENDING, null, null));
        when(client.getJob("my-project", "us-central1", "cancelled-job-1"))
            .thenReturn(jobWithState("cancelled-job-1", JobStatus.State.CANCELLED, null, null));

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofValue("etl-cluster"))
                .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        doReturn(client).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalStateException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("cancelled-job-1"));
        assertThat(exception.getMessage(), containsString("was cancelled"));
    }

    @Test
    void shouldCancelJobAndThrowTimeoutExceptionWhenMaxDurationExceeded() throws Exception {
        var client = mock(JobControllerClient.class);
        var cancelClient = mock(JobControllerClient.class);

        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenReturn(jobWithState("slow-job-1", JobStatus.State.PENDING, null, null));
        when(client.getJob("my-project", "us-central1", "slow-job-1"))
            .thenReturn(jobWithState("slow-job-1", JobStatus.State.RUNNING, null, null));

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofValue("etl-cluster"))
                .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .maxDuration(Property.ofValue(Duration.ofMillis(50)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        Mockito.doReturn(client).doReturn(cancelClient).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(TimeoutException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("slow-job-1"));
        assertThat(exception.getMessage(), containsString("The job was cancelled"));
        verify(cancelClient).cancelJob("my-project", "us-central1", "slow-job-1");
        verify(cancelClient).close();
    }

    @Test
    void shouldReportCancelFailureWhenTimeoutCancelFails() throws Exception {
        var client = mock(JobControllerClient.class);
        var cancelClient = mock(JobControllerClient.class);

        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenReturn(jobWithState("slow-job-2", JobStatus.State.PENDING, null, null));
        when(client.getJob("my-project", "us-central1", "slow-job-2"))
            .thenReturn(jobWithState("slow-job-2", JobStatus.State.RUNNING, null, null));
        when(cancelClient.cancelJob("my-project", "us-central1", "slow-job-2"))
            .thenThrow(new RuntimeException("cancel RPC failed"));

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofValue("etl-cluster"))
                .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .maxDuration(Property.ofValue(Duration.ofMillis(50)))
                .build()
        );

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        Mockito.doReturn(client).doReturn(cancelClient).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(TimeoutException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("could not be cancelled"));
        assertThat(exception.getMessage(), containsString("cancel job 'slow-job-2' in the Google Cloud Dataproc console"));
        verify(cancelClient).cancelJob("my-project", "us-central1", "slow-job-2");
        verify(cancelClient).close();
    }

    @Test
    void shouldRejectNonPositivePollInterval() {
        var task = SparkSubmit.builder()
            .id(IdUtils.create())
            .type(SparkSubmit.class.getName())
            .projectId(Property.ofValue("my-project"))
            .region(Property.ofValue("us-central1"))
            .clusterName(Property.ofValue("etl-cluster"))
            .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
            .pollInterval(Property.ofValue(Duration.ZERO))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("pollInterval"));
    }

    @Test
    void shouldRejectNonPositiveMaxDuration() {
        var task = SparkSubmit.builder()
            .id(IdUtils.create())
            .type(SparkSubmit.class.getName())
            .projectId(Property.ofValue("my-project"))
            .region(Property.ofValue("us-central1"))
            .clusterName(Property.ofValue("etl-cluster"))
            .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
            .maxDuration(Property.ofValue(Duration.ofSeconds(-1)))
            .build();

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContext));
        assertThat(exception.getMessage(), containsString("maxDuration"));
    }

    @Test
    void shouldCancelJobWhenTaskIsKilled() throws Exception {
        var client = mock(JobControllerClient.class);
        var cancelClient = mock(JobControllerClient.class);

        var taskRef = new AtomicReference<SparkSubmit>();
        when(client.submitJob(eq("my-project"), eq("us-central1"), any(Job.class)))
            .thenReturn(jobWithState("kill-job-1", JobStatus.State.PENDING, null, null));

        when(client.getJob("my-project", "us-central1", "kill-job-1"))
            .thenAnswer(invocation ->
            {
                taskRef.get().kill();
                return jobWithState("kill-job-1", JobStatus.State.RUNNING, null, null);
            });

        var task = spy(
            SparkSubmit.builder()
                .id(IdUtils.create())
                .type(SparkSubmit.class.getName())
                .projectId(Property.ofValue("my-project"))
                .region(Property.ofValue("us-central1"))
                .clusterName(Property.ofValue("etl-cluster"))
                .mainJarFileUri(Property.ofValue("gs://bucket/app.jar"))
                .pollInterval(Property.ofValue(Duration.ofMillis(10)))
                .maxDuration(Property.ofValue(Duration.ofSeconds(5)))
                .build()
        );
        taskRef.set(task);

        var settings = mock(JobControllerSettings.class);
        doReturn(connection()).when(task).gcpConnection(any(RunContext.class));
        doReturn(settings).when(task).jobControllerSettings(eq("us-central1"), any());
        Mockito.doReturn(client).doReturn(cancelClient).when(task).jobControllerClient(settings);

        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of());
        assertThrows(RuntimeException.class, () -> task.run(runContext));

        verify(cancelClient).cancelJob("my-project", "us-central1", "kill-job-1");
        verify(cancelClient).close();
    }

    private static Job jobWithState(String jobId, JobStatus.State state, String details, String driverOutputUri) {
        var statusBuilder = JobStatus.newBuilder().setState(state);
        if (details != null) {
            statusBuilder.setDetails(details);
        }
        var jobBuilder = Job.newBuilder()
            .setReference(JobReference.newBuilder().setJobId(jobId).build())
            .setStatus(statusBuilder.build());
        if (driverOutputUri != null) {
            jobBuilder.setDriverOutputResourceUri(driverOutputUri);
        }
        return jobBuilder.build();
    }
}

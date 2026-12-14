package io.kestra.plugin.gcp.dataproc.jobs;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.cloud.dataproc.v1.Job;
import com.google.cloud.dataproc.v1.JobControllerClient;
import com.google.cloud.dataproc.v1.JobControllerSettings;
import com.google.cloud.dataproc.v1.JobPlacement;
import com.google.cloud.dataproc.v1.JobReference;
import com.google.cloud.dataproc.v1.JobStatus;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.Await;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.AccessLevel;
import lombok.Builder;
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
public abstract class AbstractJob extends AbstractTask implements RunnableTask<AbstractJob.Output> {
    private static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(5);
    private static final Duration DEFAULT_MAX_DURATION = Duration.ofHours(1);

    @Schema(
        title = "Dataproc region",
        description = """
            Region endpoint used for the Dataproc JobControllerClient (for example, `us-central1` or `europe-west3`)."""
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> region;

    @Schema(
        title = "Cluster name",
        description = """
            Name of the existing Dataproc cluster on which to submit the job."""
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> clusterName;

    @Schema(
        title = "Job ID",
        description = """
            Optional custom job ID. If omitted, Dataproc generates a unique job ID automatically."""
    )
    @PluginProperty(group = "advanced")
    protected Property<String> jobId;

    @Schema(
        title = "File URIs",
        description = """
            HCFS URIs of files copied into the working directory of each executor (`gs://`, `hdfs://`, or `file://`)."""
    )
    @PluginProperty(group = "advanced")
    protected Property<List<String>> fileUris;

    @Schema(
        title = "Archive URIs",
        description = """
            HCFS URIs of archives extracted into the working directory of each executor (`.jar`, `.tar`, `.tar.gz`, `.tgz`, `.zip`)."""
    )
    @PluginProperty(group = "advanced")
    protected Property<List<String>> archiveUris;

    @Schema(
        title = "Jar URIs",
        description = """
            HCFS URIs of JAR files added to the driver and executor classpaths."""
    )
    @PluginProperty(group = "advanced")
    protected Property<List<String>> jarFileUris;

    @Schema(
        title = "Driver arguments",
        description = """
            Arguments passed to the driver. Avoid Spark configuration flags here; pass them via `properties` instead."""
    )
    @PluginProperty(group = "advanced")
    protected Property<List<String>> args;

    @Schema(
        title = "Spark properties",
        description = """
            Key-value Spark configuration properties passed to the job (for example, `spark.executor.memory: 4g`)."""
    )
    @PluginProperty(group = "advanced")
    protected Property<Map<String, String>> properties;

    @Schema(
        title = "Job labels",
        description = """
            Labels to associate with the Dataproc job for filtering and billing attribution."""
    )
    @PluginProperty(group = "advanced")
    protected Property<Map<String, String>> labels;

    @Builder.Default
    @Schema(
        title = "Poll interval",
        description = """
            Interval between status polls while waiting for the Dataproc job to reach a terminal state.
            Defaults to 5 seconds."""
    )
    @PluginProperty(group = "advanced")
    protected Property<Duration> pollInterval = Property.ofValue(DEFAULT_POLL_INTERVAL);

    @Builder.Default
    @Schema(
        title = "Maximum duration",
        description = """
            Maximum duration to wait for the Dataproc job to complete before timing out.
            Defaults to 1 hour."""
    )
    @PluginProperty(group = "advanced")
    protected Property<Duration> maxDuration = Property.ofValue(DEFAULT_MAX_DURATION);

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicReference<Runnable> killable = new AtomicReference<>();

    @ToString.Exclude
    @EqualsAndHashCode.Exclude
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicBoolean isKilled = new AtomicBoolean(false);

    protected abstract void buildJob(Job.Builder builder, RunContext runContext) throws IllegalVariableEvaluationException;

    @Override
    public Output run(RunContext runContext) throws Exception {
        var logger = runContext.logger();
        var rProjectId = runContext.render(this.projectId).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("Property 'projectId' is required to submit a Dataproc job; configure it on the task or in plugin defaults."));
        var rRegion = runContext.render(this.region).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("Property 'region' is required to connect to the regional Dataproc endpoint."));
        var rClusterName = runContext.render(this.clusterName).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("Property 'clusterName' is required to target an existing Dataproc cluster."));
        var rJobId = runContext.render(this.jobId).as(String.class).orElse(null);
        var rPollInterval = runContext.render(this.pollInterval).as(Duration.class).orElse(DEFAULT_POLL_INTERVAL);
        if (rPollInterval.isZero() || rPollInterval.isNegative()) {
            throw new IllegalArgumentException("Property 'pollInterval' must be positive, got: " + rPollInterval);
        }
        var rMaxDuration = runContext.render(this.maxDuration).as(Duration.class).orElse(DEFAULT_MAX_DURATION);
        if (rMaxDuration.isZero() || rMaxDuration.isNegative()) {
            throw new IllegalArgumentException("Property 'maxDuration' must be positive, got: " + rMaxDuration);
        }

        var jobBuilder = Job.newBuilder()
            .setPlacement(JobPlacement.newBuilder().setClusterName(rClusterName).build())
            .putAllLabels(runContext.render(this.labels).asMap(String.class, String.class));

        if (rJobId != null && !rJobId.isBlank()) {
            jobBuilder.setReference(JobReference.newBuilder().setProjectId(rProjectId).setJobId(rJobId).build());
        }

        this.buildJob(jobBuilder, runContext);

        var conn = this.gcpConnection(runContext);
        var settings = this.jobControllerSettings(rRegion, conn);
        try (var scope = GcpClientProxy.scope(conn); var client = this.jobControllerClient(settings)) {
            if (isKilled.get()) {
                throw new InterruptedException("Task was killed before submitting the Dataproc job.");
            }

            var submittedJob = client.submitJob(rProjectId, rRegion, jobBuilder.build());
            var submittedJobId = submittedJob.getReference().getJobId();
            logger.info("Submitted Dataproc job '{}' to cluster '{}' in region '{}'", submittedJobId, rClusterName, rRegion);

            killable.set(() -> safelyCancelJob(runContext, conn, settings, rProjectId, rRegion, submittedJobId, "on task kill"));

            if (isKilled.get()) {
                killable.get().run();
                throw new InterruptedException("Task was killed while submitting Dataproc job '" + submittedJobId + "'.");
            }

            Job finalJob;
            try {
                finalJob = Await.until(
                    () ->
                    {
                        if (isKilled.get()) {
                            throw new RuntimeException("Task was killed");
                        }
                        var current = client.getJob(rProjectId, rRegion, submittedJobId);
                        var state = current.getStatus().getState();
                        if (isTerminalState(state)) {
                            return current;
                        }
                        return null;
                    },
                    rPollInterval,
                    rMaxDuration
                );
            } catch (TimeoutException e) {
                var cancelled = safelyCancelJob(runContext, conn, settings, rProjectId, rRegion, submittedJobId, "after maxDuration timeout");
                var cancelNote = cancelled
                    ? ". The job was cancelled; check the Google Cloud Dataproc console or increase 'maxDuration'."
                    : " and could not be cancelled; cancel job '" + submittedJobId + "' in the Google Cloud Dataproc console.";
                throw new TimeoutException(
                    "Dataproc job '" + submittedJobId + "' on cluster '" + rClusterName
                        + "' did not complete within " + rMaxDuration
                        + cancelNote
                );
            }

            var finalState = finalJob.getStatus().getState();
            if (finalState == JobStatus.State.ERROR) {
                var details = finalJob.getStatus().getDetails();
                var detailSuffix = (details != null && !details.isBlank()) ? ": " + details : "";
                throw new IllegalStateException(
                    "Dataproc job '" + submittedJobId + "' on cluster '" + rClusterName + "' failed"
                        + detailSuffix + ". Check the Google Cloud Dataproc job logs for details."
                );
            }
            if (finalState == JobStatus.State.CANCELLED) {
                throw new IllegalStateException(
                    "Dataproc job '" + submittedJobId + "' on cluster '" + rClusterName + "' was cancelled."
                );
            }

            logger.info("Dataproc job '{}' completed with state '{}'", submittedJobId, finalState);

            var driverOutputUri = finalJob.getDriverOutputResourceUri();
            return Output.builder()
                .jobId(submittedJobId)
                .driverOutputResourceUri(driverOutputUri == null || driverOutputUri.isBlank() ? null : driverOutputUri)
                .build();
        }
    }

    JobControllerSettings jobControllerSettings(String rRegion, GcpConnection conn) throws IOException {
        return GcpClientProxy.applyGrpc(JobControllerSettings.newBuilder(), conn)
            .setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()))
            .setEndpoint(rRegion + "-dataproc.googleapis.com:443")
            .build();
    }

    JobControllerClient jobControllerClient(JobControllerSettings settings) throws IOException {
        return JobControllerClient.create(settings);
    }

    void cancelJobOnKill(GcpConnection conn, JobControllerSettings settings, String rProjectId, String rRegion, String submittedJobId) throws IOException {
        try (var scope = GcpClientProxy.scope(conn); var cancelClient = this.jobControllerClient(settings)) {
            cancelClient.cancelJob(rProjectId, rRegion, submittedJobId);
        }
    }

    private boolean safelyCancelJob(RunContext runContext, GcpConnection conn, JobControllerSettings settings, String rProjectId, String rRegion, String submittedJobId, String reason) {
        try {
            cancelJobOnKill(conn, settings, rProjectId, rRegion, submittedJobId);
            runContext.logger().info("Dataproc job '{}' cancelled {}.", submittedJobId, reason);
            return true;
        } catch (Exception e) {
            runContext.logger().warn("Failed to cancel Dataproc job '{}' {}: {}", submittedJobId, reason, e.getMessage());
            return false;
        }
    }

    static boolean isTerminalState(JobStatus.State state) {
        return state == JobStatus.State.DONE
            || state == JobStatus.State.ERROR
            || state == JobStatus.State.CANCELLED;
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            var killAction = killable.get();
            if (killAction != null) {
                killAction.run();
            }
        }
    }

    @Override
    public void stop() {
        kill();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Job ID",
            description = """
                The Dataproc job ID assigned to the submitted job."""
        )
        private final String jobId;

        @Schema(
            title = "Driver output resource URI",
            description = """
                GCS URI prefix where the Dataproc job driver output is stored, if available."""
        )
        private final String driverOutputResourceUri;
    }
}

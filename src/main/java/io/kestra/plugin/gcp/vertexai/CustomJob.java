package io.kestra.plugin.gcp.vertexai;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.cloud.aiplatform.v1.JobServiceClient;
import com.google.cloud.aiplatform.v1.JobServiceSettings;
import com.google.cloud.aiplatform.v1.JobState;
import com.google.cloud.aiplatform.v1.LocationName;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.Await;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.services.LogTailService;
import io.kestra.plugin.gcp.services.TimestampService;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.vertexai.models.CustomJobSpec;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Run a Vertex AI custom job",
    description = "Starts a custom training job in Vertex AI with the provided spec. Can stream logs, wait for completion, and optionally delete the job afterward."
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: gcp_vertexai_custom_job
                namespace: company.team

                tasks:
                  - id: custom_job
                    type: io.kestra.plugin.gcp.vertexai.CustomJob
                    projectId: my-gcp-project
                    region: europe-west1
                    displayName: Start Custom Job
                    spec:
                      workerPoolSpecs:
                      - containerSpec:
                          imageUri: gcr.io/my-gcp-project/my-dir/my-image:latest
                        machineSpec:
                          machineType: n1-standard-4
                        replicaCount: 1
                """
        )
    }
)
public class CustomJob extends AbstractTask implements RunnableTask<CustomJob.Output> {
    @Schema(
        title = "Region",
        description = "Vertex AI region for the job endpoint"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> region;

    @Schema(
        title = "Display name",
        description = "Human-friendly name for the job"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> displayName;

    @Schema(
        title = "Job spec",
        description = "CustomJobSpec defining worker pools, container/package, scheduling, etc."
    )
    @PluginProperty(group = "main")
    @NotNull
    private CustomJobSpec spec;

    @Schema(
        title = "Wait for completion",
        description = "If true (default), waits for job end and captures status/logs"
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> wait = Property.ofValue(true);

    @Schema(
        title = "Delete on completion",
        description = "If true (default), deletes the job after completion"
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> delete = Property.ofValue(true);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicReference<Runnable> killable = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicBoolean isKilled = new AtomicBoolean(false);

    @Override
    public Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();
        var conn = this.gcpConnection(runContext);
        FixedCredentialsProvider fixedCredentialsProvider = FixedCredentialsProvider.create(conn.credentials());
        AtomicBoolean stopLog = new AtomicBoolean(false);

        JobServiceSettings pipelineServiceSettings = GcpClientProxy.applyGrpc(JobServiceSettings.newBuilder(), conn)
            .setEndpoint(runContext.render(this.region).as(String.class).orElseThrow() + "-aiplatform.googleapis.com:443")
            .setCredentialsProvider(fixedCredentialsProvider)
            .build();

        String jobName = runContext.render(this.displayName).as(String.class).orElseThrow();

        try (JobServiceClient client = JobServiceClient.create(pipelineServiceSettings)) {
            com.google.cloud.aiplatform.v1.CustomJob.Builder builder = com.google.cloud.aiplatform.v1.CustomJob.newBuilder()
                .setJobSpec(this.getSpec().to(runContext))
                .setDisplayName(jobName);

            LocationName parent = LocationName.of(
                runContext.render(this.projectId).as(String.class).orElse(null),
                runContext.render(this.region).as(String.class).orElseThrow()
            );

            com.google.cloud.aiplatform.v1.CustomJob response = client.createCustomJob(parent, builder.build());

            //Set killable in case kill method is called
            killable.set(() -> safelyKillJob(runContext, pipelineServiceSettings, response.getName()));

            if (response.hasError()) {
                throw new Exception(response.getError().getMessage());
            }

            logger.info("Job created with name {}", response.getName());

            if (response.getWebAccessUrisCount() > 0) {
                logger.info("Web access: {}", response.getWebAccessUrisMap());
            }

            Output.OutputBuilder outputBuilder = Output.builder()
                .name(response.getName())
                .createDate(TimestampService.of(response.getCreateTime()))
                .updateDate(TimestampService.of(response.getUpdateTime()))
                .state(response.getState());

            Thread tailThread = null;
            try {
                tailThread = LogTailService.tail(
                    logger,
                    runContext.render(this.projectId).as(String.class).orElse(null),
                    conn,
                    "resource.labels.job_id=\"" + response.getName()
                        .substring(response.getName().lastIndexOf("/") + 1) + "\" AND " +
                        "resource.type=\"ml_job\"",
                    stopLog
                );

                if (runContext.render(this.wait).as(Boolean.class).orElseThrow()) {
                    com.google.cloud.aiplatform.v1.CustomJob result = Await.until(
                        () ->
                        {
                            com.google.cloud.aiplatform.v1.CustomJob customJob = client.getCustomJob(response.getName());

                            if (!customJob.hasEndTime()) {
                                return null;
                            }

                            return customJob;
                        },
                        Duration.ofSeconds(30)
                    );

                    stopLog.set(true);

                    outputBuilder
                        .endDate(TimestampService.of(result.getEndTime()))
                        .state(result.getState());

                    logger.info(
                        "Job {} ended in {} with status {}",
                        result.getName(),
                        Duration.between(TimestampService.of(result.getCreateTime()), TimestampService.of(result.getEndTime())),
                        result.getState()
                    );

                    // wait for logs
                    tailThread.join();

                    if (runContext.render(this.delete).as(Boolean.class).orElseThrow()) {
                        client.deleteCustomJobAsync(response.getName()).get();
                        logger.info("Job {} is deleted", response.getName());
                    }

                    if (result.hasError()) {
                        throw new Exception(result.getError().getMessage());
                    }
                }

                return outputBuilder.build();
            } finally {
                if (tailThread != null) {
                    tailThread.join();
                }
            }
        }
    }

    private static void safelyKillJob(RunContext runContext, JobServiceSettings settings, String jobName) {
        try (final JobServiceClient client = JobServiceClient.create(settings)) {
            client.cancelCustomJob(jobName);
        } catch (ApiException e) {
            runContext.logger().warn("API issue when cancelling job: {}", jobName);
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            runContext.logger().warn("Failed to cancel job: {}", jobName, e);
        }
    }

    @Override
    public void kill() {
        if (isKilled.compareAndSet(false, true)) {
            Optional.ofNullable(killable.get()).ifPresent(Runnable::run);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @NotNull
        @Schema(
            title = "Resource name of a CustomJob"
        )
        private final String name;

        @NotNull
        @Schema(
            title = "Time when the CustomJob was created"
        )
        private final Instant createDate;

        @NotNull
        @Schema(
            title = "Time when the CustomJob was updated"
        )
        private final Instant updateDate;

        @Schema(
            title = "Time when the CustomJob was ended",
            description = "Only populated when `wait` is true."
        )
        private final Instant endDate;

        @NotNull
        @Schema(
            title = "The detailed state of the CustomJob"
        )
        private final JobState state;
    }
}

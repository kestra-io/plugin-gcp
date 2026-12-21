package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.Await;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.services.LogTailService;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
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
        AtomicBoolean stopLog = new AtomicBoolean(false);

        var rProjectId = runContext.render(this.projectId).as(String.class).orElse(null);
        var rRegion = runContext.render(this.region).as(String.class).orElseThrow();
        String jobName = runContext.render(this.displayName).as(String.class).orElseThrow();

        if (rProjectId == null || rProjectId.isBlank()) {
            throw new IllegalArgumentException("Property 'projectId' is required or must be configured in credentials");
        }

        try (var scope = GcpClientProxy.scope(conn)) {
            var client = this.restClient(conn, rRegion);

            var request = new LinkedHashMap<String, Object>();
            request.put("displayName", jobName);
            request.put("jobSpec", this.getSpec().to(runContext));

            var response = client.post("projects/" + rProjectId + "/locations/" + rRegion + "/customJobs", request);
            var name = response.path("name").asText();

            // Set killable in case kill method is called
            killable.set(() -> safelyKillJob(runContext, conn, rRegion, name));

            if (response.hasNonNull("error")) {
                throw new Exception(response.path("error").path("message").asText());
            }

            logger.info("Job created with name {}", name);

            if (response.path("webAccessUris").size() > 0) {
                logger.info("Web access: {}", response.path("webAccessUris"));
            }

            Output.OutputBuilder outputBuilder = Output.builder()
                .name(name)
                .createDate(instant(response, "createTime"))
                .updateDate(instant(response, "updateTime"))
                .state(response.path("state").asText(null));

            Thread tailThread = null;
            try {
                tailThread = LogTailService.tail(
                    logger,
                    rProjectId,
                    conn,
                    "resource.labels.job_id=\"" + name.substring(name.lastIndexOf("/") + 1) + "\" AND " +
                        "resource.type=\"ml_job\"",
                    stopLog
                );

                if (runContext.render(this.wait).as(Boolean.class).orElseThrow()) {
                    var result = Await.until(
                        () ->
                        {
                            try {
                                var customJob = client.get(name);
                                return customJob.hasNonNull("endTime") ? customJob : null;
                            } catch (IOException e) {
                                throw new UncheckedIOException(e);
                            }
                        },
                        Duration.ofSeconds(30)
                    );

                    stopLog.set(true);

                    outputBuilder
                        .endDate(instant(result, "endTime"))
                        .state(result.path("state").asText(null));

                    logger.info(
                        "Job {} ended in {} with status {}",
                        name,
                        Duration.between(instant(result, "createTime"), instant(result, "endTime")),
                        result.path("state").asText()
                    );

                    // wait for logs
                    tailThread.join();

                    if (runContext.render(this.delete).as(Boolean.class).orElseThrow()) {
                        client.awaitOperation(client.delete(name), "delete job " + name);
                        logger.info("Job {} is deleted", name);
                    }

                    if (result.hasNonNull("error")) {
                        throw new Exception(result.path("error").path("message").asText());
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

    private static Instant instant(JsonNode job, String field) {
        return Instant.parse(job.path(field).asText());
    }

    private void safelyKillJob(RunContext runContext, GcpConnection conn, String region, String jobName) {
        try (var scope = GcpClientProxy.scope(conn)) {
            this.restClient(conn, region).post(jobName + ":cancel", Map.of());
        } catch (Exception e) {
            runContext.logger().warn("Failed to cancel job: {}", jobName, e);
        }
    }

    // Test seam, same pattern as the compute tasks.
    VertexAiRestClient restClient(GcpConnection conn, String region) throws IOException, GeneralSecurityException {
        return VertexAiRestClient.of(conn, region);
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
            title = "The detailed state of the CustomJob",
            description = "A Vertex AI `JobState` name such as `JOB_STATE_SUCCEEDED` or `JOB_STATE_FAILED`."
        )
        private final String state;
    }
}

package io.kestra.plugin.gcp.dataform;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.cloud.dataform.v1.CancelWorkflowInvocationRequest;
import com.google.cloud.dataform.v1.CreateWorkflowInvocationRequest;
import com.google.cloud.dataform.v1.DataformClient;
import com.google.cloud.dataform.v1.WorkflowInvocation;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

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
@Getter
@NoArgsConstructor
@ToString
@EqualsAndHashCode(callSuper = true)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Trigger a Dataform workflow in GCP",
            code = """
                id: invoke-dataform
                namespace: my.company

                tasks:
                  - id: transform
                    type: io.kestra.plugin.gcp.dataform.InvokeWorkflow
                    wait: true
                    projectId: "my-gcp-project"
                    location: "europe-west1"
                    repositoryId: "my-repo"
                    workflowConfigId: "my-config"
                """
        )
    }
)
@Schema(
    title = "Invoke a Dataform workflow in GCP",
    description = "Creates a workflow invocation on a Dataform repository. Optionally waits for completion (default true) and returns the invocation name and final state."
)
public class InvokeWorkflow extends AbstractDataForm implements RunnableTask<InvokeWorkflow.Output> {

    @NotNull
    @Schema(
        title = "Workflow config ID",
        description = "ID of the workflow config inside the repository"
    )
    @PluginProperty(group = "main")
    protected Property<String> workflowConfigId;

    @Builder.Default
    @Schema(
        title = "Wait for completion",
        description = "If true (default), polls the invocation until it leaves RUNNING"
    )
    @PluginProperty(group = "execution")
    protected Boolean wait = true;

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<DataformClient> trackedClient = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<String> trackedInvocationName = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<Logger> trackedLogger = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicBoolean isCancelled = new AtomicBoolean(false);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicBoolean cancelSent = new AtomicBoolean(false);

    protected void trackInvocation(DataformClient client, String invocationName, Logger logger) {
        this.trackedClient.set(client);
        this.trackedInvocationName.set(invocationName);
        this.trackedLogger.set(logger);
    }

    @Override
    public void kill() {
        cancelTrackedInvocation();
    }

    @Override
    public void stop() {
        cancelTrackedInvocation();
    }

    private void cancelTrackedInvocation() {
        this.isCancelled.set(true);

        var client = this.trackedClient.get();
        var invocationName = this.trackedInvocationName.get();
        if (client == null || invocationName == null || !this.cancelSent.compareAndSet(false, true)) {
            return;
        }

        try {
            client.cancelWorkflowInvocation(
                CancelWorkflowInvocationRequest.newBuilder()
                    .setName(invocationName)
                    .build()
            );
        } catch (Exception e) {
            var logger = this.trackedLogger.get();
            if (logger != null) {
                logger.warn("Failed to cancel Dataform workflow invocation '{}'", invocationName, e);
            }
        }
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        if (this.isCancelled.get()) {
            throw new InterruptedException("Task was killed/stopped before execution");
        }

        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn); var client = this.dataformClient(runContext, conn)) {
            String parent = buildRepositoryPath(runContext);

            // Render the config ID
            String configPath = String.format(
                "%s/workflowConfigs/%s",
                parent,
                runContext.render(this.workflowConfigId).as(String.class).orElseThrow()
            );

            // Build the workflow invocation with the proper field name
            WorkflowInvocation requestBody = WorkflowInvocation.newBuilder()
                .setWorkflowConfig(configPath)
                .build();

            CreateWorkflowInvocationRequest request = CreateWorkflowInvocationRequest.newBuilder()
                .setParent(parent)
                .setWorkflowInvocation(requestBody)
                .build();

            WorkflowInvocation response = client.createWorkflowInvocation(request);
            String invocationName = response.getName();
            this.trackInvocation(client, invocationName, runContext.logger());

            if (this.isCancelled.get()) {
                cancelTrackedInvocation();
                throw new InterruptedException("Dataform workflow invocation '" + invocationName + "' was cancelled because the task was killed or stopped");
            }

            if (wait) {
                WorkflowInvocation current = response;
                while (current.getState() == WorkflowInvocation.State.RUNNING) {
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                        cancelTrackedInvocation();
                        throw e;
                    }
                    if (this.isCancelled.get()) {
                        throw new InterruptedException("Dataform workflow invocation '" + invocationName + "' was cancelled because the task was killed or stopped");
                    }
                    current = client.getWorkflowInvocation(invocationName);
                }

                response = current; // Optional: return latest status
            }

            return Output.builder()
                .workflowInvocationName(response.getName())
                .workflowInvocationState(response.getState().name())
                .build();
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The full name of the workflow invocation")
        private String workflowInvocationName;

        @Schema(title = "The final state of the workflow invocation")
        private String workflowInvocationState;
    }
}

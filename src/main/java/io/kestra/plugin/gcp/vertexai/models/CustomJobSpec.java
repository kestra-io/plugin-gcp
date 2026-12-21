package io.kestra.plugin.gcp.vertexai.models;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Builder
@Jacksonized
public class CustomJobSpec {
    @Schema(
        title = "Worker pool specs",
        description = "At least one worker pool; define machine type, replica count, and container/package."
    )
    @PluginProperty(dynamic = true, group = "main")
    @NotNull
    @NotEmpty
    private List<WorkerPoolSpec> workerPoolSpecs;

    @Schema(
        title = "Service account",
        description = "Run-as service account; submitters need act-as on this account. Defaults to Vertex AI Custom Code Service Agent."
    )
    @PluginProperty(secret = true, group = "execution")
    private Property<String> serviceAccount;

    @Schema(
        title = "VPC network",
        description = "Full network name (projects/{project}/global/networks/{network}); requires Vertex AI VPC peering"
    )
    @PluginProperty(group = "advanced")
    private Property<String> network;

    @Schema(
        title = "Tensorboard",
        description = "Tensorboard resource for logs, format projects/{project}/locations/{location}/tensorboards/{tensorboard}"
    )
    @PluginProperty(group = "advanced")
    private Property<String> tensorboard;

    @Schema(
        title = "Enable web access",
        description = "Enable interactive shell access to training containers"
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> enableWebAccess;

    @Schema(
        title = "Scheduling",
        description = "Optional scheduling options (timeout, restart, etc.)"
    )
    @PluginProperty(dynamic = false, group = "advanced")
    private Scheduling scheduling;

    @Schema(
        title = "Base output directory",
        description = "GCS location for job outputs"
    )
    @PluginProperty(dynamic = false, group = "advanced")
    private GcsDestination baseOutputDirectory;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        var json = new LinkedHashMap<String, Object>();

        var rWorkerPoolSpecs = new ArrayList<Map<String, Object>>();
        for (var workerPoolSpec : this.workerPoolSpecs) {
            rWorkerPoolSpecs.add(workerPoolSpec.to(runContext));
        }
        json.put("workerPoolSpecs", rWorkerPoolSpecs);

        if (this.getServiceAccount() != null) {
            json.put("serviceAccount", runContext.render(this.getServiceAccount()).as(String.class).orElseThrow());
        }

        if (this.getNetwork() != null) {
            json.put("network", runContext.render(this.getNetwork()).as(String.class).orElseThrow());
        }

        if (this.getTensorboard() != null) {
            json.put("tensorboard", runContext.render(this.getTensorboard()).as(String.class).orElseThrow());
        }

        if (this.getEnableWebAccess() != null) {
            json.put("enableWebAccess", runContext.render(this.getEnableWebAccess()).as(Boolean.class).orElseThrow());
        }

        if (this.getScheduling() != null) {
            json.put("scheduling", this.getScheduling().to(runContext));
        }

        if (this.getBaseOutputDirectory() != null) {
            json.put("baseOutputDirectory", this.getBaseOutputDirectory().to(runContext));
        }

        return json;
    }
}

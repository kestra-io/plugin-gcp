package io.kestra.plugin.gcp.vertexai.models;

import java.util.LinkedHashMap;
import java.util.Map;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Builder
@Jacksonized
public class WorkerPoolSpec {
    @Schema(
        title = "The custom container task"
    )
    @PluginProperty(dynamic = false, group = "main")
    @NotNull
    private ContainerSpec containerSpec;

    @Schema(
        title = "The specification of a single machine"
    )
    @PluginProperty(dynamic = false, group = "main")
    @NotNull
    private MachineSpec machineSpec;

    @Schema(
        title = "The specification of the disk"
    )
    @PluginProperty(dynamic = false, group = "advanced")
    private DiscSpec discSpec;

    @Schema(
        title = "The number of worker replicas to use for this pool"
    )
    @PluginProperty(group = "advanced")
    private Property<Integer> replicaCount;

    @Schema(
        title = "The python package specs"
    )
    @PluginProperty(dynamic = false, group = "advanced")
    private PythonPackageSpec pythonPackageSpec;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        var json = new LinkedHashMap<String, Object>();
        json.put("containerSpec", this.getContainerSpec().to(runContext));
        json.put("machineSpec", this.machineSpec.to(runContext));

        if (this.getDiscSpec() != null) {
            json.put("diskSpec", this.discSpec.to(runContext));
        }

        if (this.getReplicaCount() != null) {
            json.put("replicaCount", runContext.render(this.replicaCount).as(Integer.class).orElseThrow());
        }

        if (this.getPythonPackageSpec() != null) {
            json.put("pythonPackageSpec", this.getPythonPackageSpec().to(runContext));
        }

        return json;
    }
}

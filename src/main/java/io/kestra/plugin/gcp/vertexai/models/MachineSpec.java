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
public class MachineSpec {
    @Schema(
        title = "The type of the machine",
        description = "See the [list of machine types supported for" +
            "prediction](https://cloud.google.com/vertex-ai/docs/predictions/configure-compute#machine-types)\n" +
            "See the [list of machine types supported for custom " +
            "training](https://cloud.google.com/vertex-ai/docs/training/configure-compute#machine-types)."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> machineType;

    @Schema(
        title = "The number of accelerators to attach to the machine"
    )
    @PluginProperty(group = "advanced")
    private Property<Integer> acceleratorCount;

    @Schema(
        title = "The type of accelerator(s) that may be attached to the machine"
    )
    private Property<AcceleratorType> acceleratorType;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        var json = new LinkedHashMap<String, Object>();
        json.put("machineType", runContext.render(this.getMachineType()).as(String.class).orElseThrow());
        runContext.render(this.getAcceleratorCount()).as(Integer.class).ifPresent(count -> json.put("acceleratorCount", count));
        runContext.render(this.getAcceleratorType()).as(AcceleratorType.class).ifPresent(type -> json.put("acceleratorType", type.name()));
        return json;
    }
}

package io.kestra.plugin.gcp.vertexai.models;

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
public class GcsDestination {
    @Schema(
        title = "Google Cloud Storage URI to output directory",
        description = "If the uri doesn't end with '/', a '/' will be automatically appended. The directory is created if it doesn't exist."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> outputUriPrefix;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        if (this.getOutputUriPrefix() == null) {
            return Map.of();
        }
        return Map.of("outputUriPrefix", runContext.render(this.getOutputUriPrefix()).as(String.class).orElseThrow());
    }
}

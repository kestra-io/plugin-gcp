package io.kestra.plugin.gcp.vertexai.models;

import java.util.LinkedHashMap;
import java.util.List;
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
public class ContainerSpec {
    @Schema(
        title = "The URI of a container image in the Container Registry that is to be run on each worker replica",
        description = "Must be on google container registry, example: `gcr.io/{{ project }}/{{ dir }}/{{ image }}:{{ tag }}`"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> imageUri;

    @Schema(
        title = "The command to be invoked when the container is started",
        description = "It overrides the entrypoint instruction in Dockerfile when provided."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> commands;

    @Schema(
        title = "The arguments to be passed when starting the container"
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> args;

    @Schema(
        title = "Environment variables to be passed to the container",
        description = "Maximum limit is 100."
    )
    @PluginProperty(group = "execution")
    private Property<Map<String, String>> env;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        var json = new LinkedHashMap<String, Object>();
        json.put("imageUri", runContext.render(this.getImageUri()).as(String.class).orElseThrow());

        var rCommands = runContext.render(this.getCommands()).asList(String.class);
        if (!rCommands.isEmpty()) {
            json.put("command", rCommands);
        }

        var rArgs = runContext.render(this.getArgs()).asList(String.class);
        if (!rArgs.isEmpty()) {
            json.put("args", rArgs);
        }

        if (this.getEnv() != null) {
            var rEnv = envVars(runContext.render(this.getEnv()).asMap(String.class, String.class));
            if (!rEnv.isEmpty()) {
                json.put("env", rEnv);
            }
        }

        return json;
    }

    static List<Map<String, String>> envVars(Map<String, String> env) {
        return env.entrySet().stream()
            .map(e -> Map.of("name", e.getKey(), "value", e.getValue()))
            .toList();
    }
}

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
public class PythonPackageSpec {
    @Schema(
        title = "The Google Cloud Storage location of the Python package files which are the training program and its dependent packages",
        description = "The maximum number of package URIs is 100."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> packageUris;

    @Schema(
        title = "Command line arguments passed to the Python task",
        description = "The arguments to pass to the Python module being run."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> args;

    @Schema(
        title = "Environment variables to be passed to the python module",
        description = "Maximum limit is 100."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<Map<String, String>> envs;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        var json = new LinkedHashMap<String, Object>();

        var renderedPackage = runContext.render(this.packageUris).asList(String.class);
        if (!renderedPackage.isEmpty()) {
            json.put("packageUris", renderedPackage);
        }

        var renderedArgs = runContext.render(this.args).asList(String.class);
        if (!renderedArgs.isEmpty()) {
            json.put("args", renderedArgs);
        }

        var renderedEnvs = runContext.render(this.envs).asMap(String.class, String.class);
        if (!renderedEnvs.isEmpty()) {
            json.put("env", ContainerSpec.envVars(renderedEnvs));
        }

        return json;
    }
}

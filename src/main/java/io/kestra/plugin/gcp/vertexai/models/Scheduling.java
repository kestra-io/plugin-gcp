package io.kestra.plugin.gcp.vertexai.models;

import java.time.Duration;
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
public class Scheduling {
    @Schema(
        title = "The maximum job running time"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<Duration> timeOut;

    @Schema(
        title = "Restarts the entire CustomJob if a worker gets restarted",
        description = "This feature can be used by distributed training jobs that are not resilient to workers leaving and joining a job."
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<Boolean> restartJobOnWorkerRestart;

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        var json = new LinkedHashMap<String, Object>();

        if (this.getTimeOut() != null) {
            var timeOutRendered = runContext.render(this.getTimeOut()).as(Duration.class).orElseThrow();
            json.put("timeout", protoDuration(timeOutRendered));
        }

        if (this.getRestartJobOnWorkerRestart() != null) {
            json.put("restartJobOnWorkerRestart", runContext.render(this.getRestartJobOnWorkerRestart()).as(Boolean.class).orElseThrow());
        }

        return json;
    }

    // JSON mapping of google.protobuf.Duration: decimal seconds with an `s` suffix.
    static String protoDuration(Duration duration) {
        var nanos = duration.getNano();
        return duration.getSeconds() + (nanos == 0 ? "" : "." + String.format("%09d", nanos).replaceAll("0+$", "")) + "s";
    }
}

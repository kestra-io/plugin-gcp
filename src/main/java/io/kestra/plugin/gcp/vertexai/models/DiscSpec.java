package io.kestra.plugin.gcp.vertexai.models;

import java.util.Locale;
import java.util.Map;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Builder
@Jacksonized
public class DiscSpec {
    @Schema(
        title = "Type of the boot disk"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<DiskType> bootDiskType = Property.ofValue(DiskType.PD_SSD);

    @Schema(
        title = "Size in GB of the boot disk"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Integer> bootDiskSizeGb = Property.ofValue(100);

    public Map<String, Object> to(RunContext runContext) throws IllegalVariableEvaluationException {
        return Map.of(
            "bootDiskType", runContext.render(this.getBootDiskType()).as(DiskType.class).orElseThrow().value(),
            "bootDiskSizeGb", runContext.render(this.getBootDiskSizeGb()).as(Integer.class).orElseThrow()
        );
    }

    public enum DiskType {
        PD_SSD,
        PD_STANDARD;

        public String value() {
            return this.name().replace("_", "-").toLowerCase(Locale.ROOT);
        }
    }
}

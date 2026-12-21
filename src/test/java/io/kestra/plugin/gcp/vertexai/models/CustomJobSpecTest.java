package io.kestra.plugin.gcp.vertexai.models;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

@KestraTest
class CustomJobSpecTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldMapTheSpecToTheVertexAiJsonShape() throws Exception {
        var spec = CustomJobSpec.builder()
            .workerPoolSpecs(
                List.of(
                    WorkerPoolSpec.builder()
                        .containerSpec(
                            ContainerSpec.builder()
                                .imageUri(Property.ofValue("gcr.io/p/image:latest"))
                                .args(Property.ofValue(List.of("--epochs", "3")))
                                .env(Property.ofValue(Map.of("MODE", "train")))
                                .build()
                        )
                        .machineSpec(
                            MachineSpec.builder()
                                .machineType(Property.ofValue("n1-standard-4"))
                                .acceleratorType(Property.ofValue(AcceleratorType.NVIDIA_TESLA_T4))
                                .acceleratorCount(Property.ofValue(1))
                                .build()
                        )
                        .discSpec(DiscSpec.builder().build())
                        .replicaCount(Property.ofValue(2))
                        .build()
                )
            )
            .serviceAccount(Property.ofValue("sa@p.iam.gserviceaccount.com"))
            .enableWebAccess(Property.ofValue(true))
            .scheduling(
                Scheduling.builder()
                    .timeOut(Property.ofValue(Duration.ofSeconds(3600).plusMillis(500)))
                    .restartJobOnWorkerRestart(Property.ofValue(true))
                    .build()
            )
            .baseOutputDirectory(GcsDestination.builder().outputUriPrefix(Property.ofValue("gs://bucket/out/")).build())
            .build();

        var json = JacksonMapper.ofJson().valueToTree(spec.to(runContextFactory.of(Map.of())));

        assertThat(json.at("/workerPoolSpecs/0/containerSpec/imageUri").asText(), is("gcr.io/p/image:latest"));
        assertThat(json.at("/workerPoolSpecs/0/containerSpec/args/1").asText(), is("3"));
        assertThat(json.at("/workerPoolSpecs/0/containerSpec/env/0/name").asText(), is("MODE"));
        assertThat(json.at("/workerPoolSpecs/0/containerSpec/env/0/value").asText(), is("train"));
        assertThat(json.at("/workerPoolSpecs/0/containerSpec").has("command"), is(false));
        assertThat(json.at("/workerPoolSpecs/0/machineSpec/acceleratorType").asText(), is("NVIDIA_TESLA_T4"));
        assertThat(json.at("/workerPoolSpecs/0/machineSpec/acceleratorCount").asInt(), is(1));
        assertThat(json.at("/workerPoolSpecs/0/diskSpec/bootDiskType").asText(), is("pd-ssd"));
        assertThat(json.at("/workerPoolSpecs/0/diskSpec/bootDiskSizeGb").asInt(), is(100));
        assertThat(json.at("/workerPoolSpecs/0/replicaCount").asInt(), is(2));
        assertThat(json.at("/serviceAccount").asText(), is("sa@p.iam.gserviceaccount.com"));
        assertThat(json.at("/enableWebAccess").asBoolean(), is(true));
        assertThat(json.at("/scheduling/timeout").asText(), is("3600.5s"));
        assertThat(json.at("/scheduling/restartJobOnWorkerRestart").asBoolean(), is(true));
        assertThat(json.at("/baseOutputDirectory/outputUriPrefix").asText(), is("gs://bucket/out/"));
    }
}

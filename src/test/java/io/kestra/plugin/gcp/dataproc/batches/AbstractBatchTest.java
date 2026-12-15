package io.kestra.plugin.gcp.dataproc.batches;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.cloud.dataproc.v1.RuntimeConfig;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
class AbstractBatchTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldRenderNameOnlyOnce() throws Exception {
        var task = PySparkSubmit.builder()
            .name(Property.ofExpression("{{ batchName }}"))
            .build();

        var runContext = runContextFactory.of(
            Map.of(
                "batchName", "{{ 7 * 7 }}",
                "execution", Map.of("id", "abc")
            )
        );

        assertThat(task.buildBatchId(runContext), is("7-7-abc"));
    }

    @Test
    void shouldTruncateBatchIdTo63Characters() throws Exception {
        var task = PySparkSubmit.builder()
            .name(Property.ofValue("a".repeat(70)))
            .build();

        var runContext = runContextFactory.of(Map.of("execution", Map.of("id", "abc")));

        assertThat(task.buildBatchId(runContext), is("a".repeat(63)));
    }

    @Test
    void shouldRenderRuntimePropertiesOnlyOnce() throws Exception {
        var task = PySparkSubmit.builder()
            .runtime(
                AbstractBatch.RuntimeConfiguration.builder()
                    .properties(Property.ofExpression("{\"spark.app.name\": \"{{ appName }}\"}"))
                    .build()
            )
            .build();

        var config = task.buildRuntimeConfig(runContextFactory.of(Map.of("appName", "{{ 7 * 7 }}")));

        assertThat(config.getPropertiesMap(), is(Map.of("spark.app.name", "{{ 7 * 7 }}")));
    }

    @Test
    void shouldSetOnlyTheRuntimeFieldsThatAreGiven() throws Exception {
        var task = PySparkSubmit.builder()
            .runtime(
                AbstractBatch.RuntimeConfiguration.builder()
                    .version(Property.ofExpression("{{ runtimeVersion }}"))
                    .build()
            )
            .build();

        var config = task.buildRuntimeConfig(runContextFactory.of(Map.of("runtimeVersion", "2.2")));

        assertThat(config, is(RuntimeConfig.newBuilder().setVersion("2.2").build()));
    }
}

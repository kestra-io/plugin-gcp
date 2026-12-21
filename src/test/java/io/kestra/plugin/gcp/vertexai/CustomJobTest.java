package io.kestra.plugin.gcp.vertexai;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.auth.oauth2.GoogleCredentials;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.gcp.vertexai.models.ContainerSpec;
import io.kestra.plugin.gcp.vertexai.models.CustomJobSpec;
import io.kestra.plugin.gcp.vertexai.models.MachineSpec;
import io.kestra.plugin.gcp.vertexai.models.WorkerPoolSpec;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
class CustomJobTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldFailClearlyWhenProjectIdIsMissing() throws Exception {
        var task = spy(
            CustomJob.builder()
                .id("custom_job_" + IdUtils.create())
                .type(CustomJob.class.getName())
                .region(Property.ofValue("us-central1"))
                .displayName(Property.ofValue("job"))
                .spec(
                    CustomJobSpec.builder()
                        .workerPoolSpecs(
                            List.of(
                                WorkerPoolSpec.builder()
                                    .containerSpec(ContainerSpec.builder().imageUri(Property.ofValue("gcr.io/p/i")).build())
                                    .machineSpec(MachineSpec.builder().machineType(Property.ofValue("n1-standard-4")).build())
                                    .build()
                            )
                        )
                        .build()
                )
                .build()
        );
        doReturn(mock(GoogleCredentials.class)).when(task).credentials(any());

        var exception = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of(Map.of())));

        assertThat(exception.getMessage(), containsString("Property 'projectId' is required"));
    }
}

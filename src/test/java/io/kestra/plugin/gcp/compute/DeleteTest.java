package io.kestra.plugin.gcp.compute;

import java.time.Duration;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.devskiller.friendly_id.FriendlyId;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.common.collect.ImmutableMap;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.TestsUtils;

import io.micronaut.context.annotation.Value;
import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
public class DeleteTest extends ComputeWireMock {

    @Inject
    private RunContextFactory runContextFactory;

    @Value("${kestra.tasks.dataproc.project}")
    private String project;

    @Test
    void defaultsToWaitingWithATenMinuteTimeout() throws Exception {
        var delete = Delete.builder()
            .id("compute-delete-" + FriendlyId.createFriendlyId())
            .type(Delete.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("kestra-job-42"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, delete, ImmutableMap.of());

        assertThat(runContext.render(delete.getWaitUntilDeleted()).as(Boolean.class).orElseThrow(), is(true));
        assertThat(runContext.render(delete.getTimeout()).as(Duration.class).orElseThrow(), is(Duration.ofMinutes(10)));
    }

    private Delete deleteTask() throws Exception {
        var delete = spy(
            Delete.builder()
                .id("compute-delete")
                .type(Delete.class.getName())
                .projectId(Property.ofValue("my-project"))
                .zone(Property.ofValue("us-central1-a"))
                .instanceName(Property.ofValue("vm1"))
                .build()
        );

        doReturn(mock(GoogleCredentials.class)).when(delete).credentials(any());
        doReturn(compute()).when(delete).computeClient(any());
        return delete;
    }

    @Test
    void runWaitsAndReturnsDeleted() throws Exception {
        wireMock.stubFor(get(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(aResponse().withBody(instance("RUNNING"))));
        wireMock.stubFor(delete(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(aResponse().withBody(operation("RUNNING"))));
        wireMock.stubFor(get(urlPathEqualTo(OPERATIONS + "/op-1")).willReturn(aResponse().withBody(operation("DONE"))));

        var delete = deleteTask();
        var output = delete.run(TestsUtils.mockRunContext(runContextFactory, delete, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getInstanceId(), is("123"));
        assertThat(output.getStatus(), is("DELETED"));
    }

    @Test
    void runIsIdempotentWhenInstanceAlreadyGone() throws Exception {
        wireMock.stubFor(
            get(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(
                aResponse().withStatus(404).withHeader("Content-Type", "application/json")
                    .withBody("""
                        {"error": {"code": 404, "message": "not found"}}""")
            )
        );

        var delete = deleteTask();
        var output = delete.run(TestsUtils.mockRunContext(runContextFactory, delete, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getInstanceId(), is(nullValue()));
        assertThat(output.getStatus(), is("DELETED"));
        // Must not attempt the delete call when the instance is already gone.
        wireMock.verify(0, deleteRequestedFor(urlPathEqualTo(INSTANCES + "/vm1")));
    }

    @Test
    void runFailsOnNon404LookupErrors() throws Exception {
        wireMock.stubFor(
            get(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(
                aResponse().withStatus(403).withHeader("Content-Type", "application/json")
                    .withBody("""
                        {"error": {"code": 403, "message": "Required compute.instances.get permission"}}""")
            )
        );

        var delete = deleteTask();
        var runContext = TestsUtils.mockRunContext(runContextFactory, delete, ImmutableMap.of());

        var exception = assertThrows(IllegalStateException.class, () -> delete.run(runContext));
        assertThat(exception.getMessage(), containsString("HTTP 403"));
        wireMock.verify(0, deleteRequestedFor(urlPathEqualTo(INSTANCES + "/vm1")));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "GOOGLE_APPLICATION_CREDENTIALS", matches = ".+")
    @Disabled("Requires a real Compute Engine VM, run manually against GCP")
    void run() throws Exception {
        var delete = Delete.builder()
            .id(Delete.class.getSimpleName())
            .type(Delete.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("kestra-job-42"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, delete, ImmutableMap.of());

        Delete.Output output = delete.run(runContext);
        assertThat(output.getStatus(), is("DELETED"));
    }
}

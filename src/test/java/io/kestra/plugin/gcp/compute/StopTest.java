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
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
public class StopTest extends ComputeWireMock {

    @Inject
    private RunContextFactory runContextFactory;

    @Value("${kestra.tasks.dataproc.project}")
    private String project;

    @Test
    void defaultsToWaitingWithATenMinuteTimeout() throws Exception {
        var stop = Stop.builder()
            .id("compute-stop-" + FriendlyId.createFriendlyId())
            .type(Stop.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("my-batch-vm"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, stop, ImmutableMap.of());

        assertThat(runContext.render(stop.getWaitUntilStopped()).as(Boolean.class).orElseThrow(), is(true));
        assertThat(runContext.render(stop.getTimeout()).as(Duration.class).orElseThrow(), is(Duration.ofMinutes(10)));
    }

    private Stop stopTask() throws Exception {
        var stop = spy(
            Stop.builder()
                .id("compute-stop")
                .type(Stop.class.getName())
                .projectId(Property.ofValue("my-project"))
                .zone(Property.ofValue("us-central1-a"))
                .instanceName(Property.ofValue("vm1"))
                .build()
        );

        doReturn(mock(GoogleCredentials.class)).when(stop).credentials(any());
        doReturn(compute()).when(stop).computeClient(any());
        return stop;
    }

    @Test
    void runWaitsAndReturnsInstanceOutput() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(INSTANCES + "/vm1/stop")).willReturn(aResponse().withBody(operation("RUNNING"))));
        wireMock.stubFor(get(urlPathEqualTo(OPERATIONS + "/op-1")).willReturn(aResponse().withBody(operation("DONE"))));
        wireMock.stubFor(get(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(aResponse().withBody(instance("TERMINATED"))));

        var stop = stopTask();
        var output = stop.run(TestsUtils.mockRunContext(runContextFactory, stop, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getStatus(), is("TERMINATED"));
    }

    @Test
    void runFailsWithStatusAndGoogleMessageWhenInstanceIsMissing() throws Exception {
        wireMock.stubFor(
            post(urlPathEqualTo(INSTANCES + "/vm1/stop")).willReturn(
                aResponse().withStatus(404).withHeader("Content-Type", "application/json")
                    .withBody("""
                        {"error": {"code": 404, "message": "The resource 'vm1' was not found"}}""")
            )
        );

        var stop = stopTask();
        var runContext = TestsUtils.mockRunContext(runContextFactory, stop, ImmutableMap.of());

        var exception = assertThrows(IllegalStateException.class, () -> stop.run(runContext));
        assertThat(exception.getMessage(), containsString("HTTP 404"));
        assertThat(exception.getMessage(), containsString("was not found"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "GOOGLE_APPLICATION_CREDENTIALS", matches = ".+")
    @Disabled("Requires a real Compute Engine VM, run manually against GCP")
    void run() throws Exception {
        var stop = Stop.builder()
            .id(Stop.class.getSimpleName())
            .type(Stop.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("my-batch-vm"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, stop, ImmutableMap.of());

        Stop.Output output = stop.run(runContext);
        assertThat(output.getStatus(), notNullValue());
    }
}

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
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
public class StartTest extends ComputeWireMock {

    @Inject
    private RunContextFactory runContextFactory;

    @Value("${kestra.tasks.dataproc.project}")
    private String project;

    @Test
    void defaultsToWaitingWithATenMinuteTimeout() throws Exception {
        var start = Start.builder()
            .id("compute-start-" + FriendlyId.createFriendlyId())
            .type(Start.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("my-batch-vm"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, start, ImmutableMap.of());

        assertThat(runContext.render(start.getWaitUntilRunning()).as(Boolean.class).orElseThrow(), is(true));
        assertThat(runContext.render(start.getTimeout()).as(Duration.class).orElseThrow(), is(Duration.ofMinutes(10)));
    }

    private Start startTask(boolean waitUntilRunning) throws Exception {
        var start = spy(
            Start.builder()
                .id("compute-start")
                .type(Start.class.getName())
                .projectId(Property.ofValue("my-project"))
                .zone(Property.ofValue("us-central1-a"))
                .instanceName(Property.ofValue("vm1"))
                .waitUntilRunning(Property.ofValue(waitUntilRunning))
                .build()
        );

        doReturn(mock(GoogleCredentials.class)).when(start).credentials(any());
        doReturn(compute()).when(start).computeClient(any());
        return start;
    }

    @Test
    void runWaitsAndReturnsInstanceOutput() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(INSTANCES + "/vm1/start")).willReturn(aResponse().withBody(operation("RUNNING"))));
        wireMock.stubFor(get(urlPathEqualTo(OPERATIONS + "/op-1")).willReturn(aResponse().withBody(operation("DONE"))));
        wireMock.stubFor(get(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(aResponse().withBody(instance("RUNNING"))));

        var start = startTask(true);
        var output = start.run(TestsUtils.mockRunContext(runContextFactory, start, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getInstanceId(), is("123"));
        assertThat(output.getStatus(), is("RUNNING"));
        assertThat(output.getExternalIp(), is("34.1.2.3"));
    }

    @Test
    void runWithoutWaitingReturnsStagingWithoutQueryingInstance() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(INSTANCES + "/vm1/start")).willReturn(aResponse().withBody(operation("PENDING"))));

        var start = startTask(false);
        var output = start.run(TestsUtils.mockRunContext(runContextFactory, start, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getStatus(), is("STAGING"));
        wireMock.verify(0, getRequestedFor(urlPathEqualTo(INSTANCES + "/vm1")));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "GOOGLE_APPLICATION_CREDENTIALS", matches = ".+")
    @Disabled("Starts a real billable Compute Engine VM, run manually against GCP")
    void run() throws Exception {
        var start = Start.builder()
            .id(Start.class.getSimpleName())
            .type(Start.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("my-batch-vm"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, start, ImmutableMap.of());

        Start.Output output = start.run(runContext);
        assertThat(output.getStatus(), notNullValue());
    }
}

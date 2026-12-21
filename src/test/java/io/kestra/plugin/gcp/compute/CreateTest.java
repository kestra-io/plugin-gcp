package io.kestra.plugin.gcp.compute;

import java.util.List;
import java.util.Map;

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
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

@KestraTest
public class CreateTest extends ComputeWireMock {

    @Inject
    private RunContextFactory runContextFactory;

    @Value("${kestra.tasks.dataproc.project}")
    private String project;

    @Test
    void buildsInstanceResourceFromRenderedProperties() throws Exception {
        var create = Create.builder()
            .id("compute-create-" + FriendlyId.createFriendlyId())
            .type(Create.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("kestra-test-vm"))
            .machineType(Property.ofValue("n1-standard-1"))
            .sourceImage(Property.ofValue("projects/debian-cloud/global/images/family/debian-11"))
            .tags(Property.ofValue(List.of("kestra", "batch")))
            .metadata(Property.ofValue(Map.of("env", "test")))
            .startupScript(Property.ofValue("echo hello"))
            .diskSizeGb(Property.ofValue(50))
            .diskType(Property.ofValue("pd-ssd"))
            .preemptible(Property.ofValue(true))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of());

        var instance = create.buildInstanceResource(runContext, "us-central1-a", "kestra-test-vm");

        assertThat(instance.getName(), is("kestra-test-vm"));
        assertThat(instance.getMachineType(), is("zones/us-central1-a/machineTypes/n1-standard-1"));
        assertThat(instance.getScheduling().getPreemptible(), is(true));

        assertThat(instance.getDisks(), hasSize(1));
        var disk = instance.getDisks().getFirst();
        assertThat(disk.getBoot(), is(true));
        assertThat(disk.getAutoDelete(), is(true));
        assertThat(disk.getInitializeParams().getSourceImage(), is("projects/debian-cloud/global/images/family/debian-11"));
        assertThat(disk.getInitializeParams().getDiskSizeGb(), is(50L));
        assertThat(disk.getInitializeParams().getDiskType(), is("zones/us-central1-a/diskTypes/pd-ssd"));

        assertThat(instance.getNetworkInterfaces(), hasSize(1));
        var networkInterface = instance.getNetworkInterfaces().getFirst();
        assertThat(networkInterface.getNetwork(), is("global/networks/default"));
        assertThat(networkInterface.getAccessConfigs(), hasSize(1));

        assertThat(instance.getTags().getItems(), is(List.of("kestra", "batch")));

        var metadataItems = instance.getMetadata().getItems();
        assertThat(metadataItems.stream().anyMatch(item -> item.getKey().equals("env") && item.getValue().equals("test")), is(true));
        assertThat(metadataItems.stream().anyMatch(item -> item.getKey().equals("startup-script") && item.getValue().equals("echo hello")), is(true));
    }

    @Test
    void buildsMinimalInstanceResourceWithDefaults() throws Exception {
        var create = Create.builder()
            .id("compute-create-" + FriendlyId.createFriendlyId())
            .type(Create.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("kestra-test-vm"))
            .machineType(Property.ofValue("n1-standard-1"))
            .sourceImage(Property.ofValue("projects/debian-cloud/global/images/family/debian-11"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of());

        var instance = create.buildInstanceResource(runContext, "us-central1-a", "kestra-test-vm");

        assertThat(instance.getTags(), is(nullValue()));
        assertThat(instance.getMetadata(), is(nullValue()));
        assertThat(instance.getScheduling().getPreemptible(), is(false));
        assertThat(instance.getNetworkInterfaces().getFirst().getNetwork(), is("global/networks/default"));
    }

    @Test
    void doesNotForceDefaultNetworkWhenOnlySubnetworkIsSet() throws Exception {
        // On projects with a custom subnet-mode network, forcing the default network alongside a subnetwork is
        // rejected by GCP. When only the subnetwork is set, the network must be left unset so GCP infers it.
        var create = Create.builder()
            .id("compute-create-" + FriendlyId.createFriendlyId())
            .type(Create.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("kestra-test-vm"))
            .machineType(Property.ofValue("n1-standard-1"))
            .sourceImage(Property.ofValue("projects/debian-cloud/global/images/family/debian-11"))
            .subnetworkName(Property.ofValue("regions/us-central1/subnetworks/my-subnet"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of());

        var networkInterface = create.buildInstanceResource(runContext, "us-central1-a", "kestra-test-vm")
            .getNetworkInterfaces().getFirst();

        assertThat(networkInterface.getSubnetwork(), is("regions/us-central1/subnetworks/my-subnet"));
        assertThat(networkInterface.getNetwork(), is(nullValue()));
    }

    private Create createTask(boolean waitUntilRunning) throws Exception {
        var create = spy(
            Create.builder()
                .id("compute-create")
                .type(Create.class.getName())
                .projectId(Property.ofValue("my-project"))
                .zone(Property.ofValue("us-central1-a"))
                .instanceName(Property.ofValue("vm1"))
                .machineType(Property.ofValue("e2-micro"))
                .sourceImage(Property.ofValue("projects/debian-cloud/global/images/family/debian-12"))
                .waitUntilRunning(Property.ofValue(waitUntilRunning))
                .build()
        );

        doReturn(mock(GoogleCredentials.class)).when(create).credentials(any());
        doReturn(compute()).when(create).computeClient(any());
        return create;
    }

    @Test
    void runWaitsAndReturnsInstanceOutput() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(INSTANCES)).willReturn(aResponse().withBody(operation("RUNNING"))));
        wireMock.stubFor(get(urlPathEqualTo(OPERATIONS + "/op-1")).willReturn(aResponse().withBody(operation("DONE"))));
        wireMock.stubFor(get(urlPathEqualTo(INSTANCES + "/vm1")).willReturn(aResponse().withBody(instance("RUNNING"))));

        var create = createTask(true);
        var output = create.run(TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getInstanceId(), is("123"));
        assertThat(output.getStatus(), is("RUNNING"));
        assertThat(output.getExternalIp(), is("34.1.2.3"));
        assertThat(output.getInternalIp(), is("10.0.0.2"));

        wireMock.verify(
            postRequestedFor(urlPathEqualTo(INSTANCES)).withRequestBody(
                equalToJson(
                    """
                        {"name": "vm1", "machineType": "zones/us-central1-a/machineTypes/e2-micro",
                         "scheduling": {"preemptible": false},
                         "networkInterfaces": [{"network": "global/networks/default",
                           "accessConfigs": [{"name": "External NAT", "type": "ONE_TO_ONE_NAT"}]}]}""",
                    true,
                    true
                )
            )
        );
    }

    @Test
    void runWithoutWaitingReturnsProvisioningWithoutQueryingInstance() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(INSTANCES)).willReturn(aResponse().withBody(operation("PENDING"))));

        var create = createTask(false);
        var output = create.run(TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of()));

        assertThat(output.getInstanceName(), is("vm1"));
        assertThat(output.getStatus(), is("PROVISIONING"));
        // Must not query a not-yet-existing instance when the caller opted out of waiting.
        wireMock.verify(0, getRequestedFor(urlPathEqualTo(INSTANCES + "/vm1")));
    }

    @Test
    void runFailsWithStatusAndGoogleMessageWhenInsertIsRejected() throws Exception {
        wireMock.stubFor(
            post(urlPathEqualTo(INSTANCES)).willReturn(
                aResponse().withStatus(409).withHeader("Content-Type", "application/json")
                    .withBody("""
                        {"error": {"code": 409, "message": "The resource 'vm1' already exists"}}""")
            )
        );

        var create = createTask(true);
        var runContext = TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of());

        var exception = assertThrows(IllegalStateException.class, () -> create.run(runContext));
        assertThat(exception.getMessage(), containsString("HTTP 409"));
        assertThat(exception.getMessage(), containsString("already exists"));
    }

    @Test
    void runFailsWhenOperationReportsAnError() throws Exception {
        wireMock.stubFor(post(urlPathEqualTo(INSTANCES)).willReturn(aResponse().withBody(operation("RUNNING"))));
        wireMock.stubFor(
            get(urlPathEqualTo(OPERATIONS + "/op-1")).willReturn(
                aResponse().withBody("""
                    {"name": "op-1", "status": "DONE",
                     "error": {"errors": [{"code": "QUOTA_EXCEEDED", "message": "Not enough quota"}]}}""")
            )
        );

        var create = createTask(true);
        var runContext = TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of());

        var exception = assertThrows(IllegalStateException.class, () -> create.run(runContext));
        assertThat(exception.getMessage(), is("Compute Engine operation failed: QUOTA_EXCEEDED: Not enough quota"));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "GOOGLE_APPLICATION_CREDENTIALS", matches = ".+")
    @Disabled("Creates a real billable Compute Engine VM, run manually against GCP")
    void run() throws Exception {
        var create = Create.builder()
            .id(Create.class.getSimpleName())
            .type(Create.class.getName())
            .projectId(Property.ofValue(project))
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("kestra-test-vm"))
            .machineType(Property.ofValue("n1-standard-1"))
            .sourceImage(Property.ofValue("projects/debian-cloud/global/images/family/debian-11"))
            .build();

        RunContext runContext = TestsUtils.mockRunContext(runContextFactory, create, ImmutableMap.of());

        Create.Output output = create.run(runContext);
        assertThat(output.getInstanceName(), is("kestra-test-vm"));
        assertThat(output.getStatus(), notNullValue());
    }
}

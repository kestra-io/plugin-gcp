package io.kestra.plugin.gcp.compute;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.google.api.services.compute.model.AccessConfig;
import com.google.api.services.compute.model.AttachedDisk;
import com.google.api.services.compute.model.AttachedDiskInitializeParams;
import com.google.api.services.compute.model.Instance;
import com.google.api.services.compute.model.Metadata;
import com.google.api.services.compute.model.NetworkInterface;
import com.google.api.services.compute.model.Scheduling;
import com.google.api.services.compute.model.Tags;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode(callSuper = true)
@Getter
@NoArgsConstructor
@Schema(
    title = "Create a Compute Engine instance",
    description = "Creates a new virtual machine instance on Google Compute Engine, with an optional startup script, network tags, and custom metadata. " +
        "By default, an ephemeral external IP is attached to the instance's default network interface."
)
@Plugin(
    examples = {
        @Example(
            title = "Create a VM instance and then stop it.",
            full = true,
            code = """
                id: compute_engine_create
                namespace: company.team

                tasks:
                  - id: create_instance
                    type: io.kestra.plugin.gcp.compute.Create
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_KEY') }}"
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    zone: "us-central1-a"
                    instanceName: "kestra-job-{{ execution.id }}"
                    machineType: "n1-standard-2"
                    sourceImage: "projects/debian-cloud/global/images/family/debian-11"
                    startupScript: "apt-get update && apt-get install -y python3"
                    waitUntilRunning: "true"

                  - id: stop_instance
                    type: io.kestra.plugin.gcp.compute.Stop
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_KEY') }}"
                    projectId: "{{ secret('GCP_PROJECT_ID') }}"
                    zone: "us-central1-a"
                    instanceName: "{{ outputs.create_instance.instanceName }}"
                """
        )
    }
)
public class Create extends AbstractComputeTask implements RunnableTask<AbstractComputeTask.Output> {

    private static final String DEFAULT_NETWORK = "global/networks/default";

    @NotNull
    @Schema(
        title = "The machine type to use for the instance",
        description = "e.g. `n1-standard-1`."
    )
    @PluginProperty(group = "main")
    private Property<String> machineType;

    @NotNull
    @Schema(
        title = "The boot disk source image",
        description = "e.g. `projects/debian-cloud/global/images/family/debian-11`."
    )
    @PluginProperty(group = "main")
    private Property<String> sourceImage;

    @Schema(
        title = "The network to attach the instance to",
        description = "e.g. `global/networks/my-network`. When neither `networkName` nor `subnetworkName` is set, " +
            "the project's `default` network is used. On projects that use a custom subnet-mode network, leave this " +
            "unset and set `subnetworkName` instead so the network is inferred from the subnetwork."
    )
    @PluginProperty(group = "advanced")
    private Property<String> networkName;

    @Schema(
        title = "The subnetwork to attach the instance to",
        description = "e.g. `regions/us-central1/subnetworks/my-subnetwork`. Required on projects whose network is in " +
            "custom subnet mode."
    )
    @PluginProperty(group = "advanced")
    private Property<String> subnetworkName;

    @Schema(
        title = "Network tags to apply to the instance"
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> tags;

    @Schema(
        title = "Custom metadata key-value pairs to attach to the instance"
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, String>> metadata;

    @Schema(
        title = "A startup script to run when the instance boots",
        description = "Stored as the `startup-script` instance metadata entry."
    )
    @PluginProperty(group = "advanced")
    private Property<String> startupScript;

    @Schema(
        title = "The boot disk size, in GB",
        description = "Must be at least 10GB, the minimum GCP allows for most public images."
    )
    @PluginProperty(group = "advanced")
    private Property<Integer> diskSizeGb;

    @Schema(
        title = "The boot disk type",
        description = "e.g. `pd-standard`, `pd-ssd`."
    )
    @PluginProperty(group = "advanced")
    private Property<String> diskType;

    @Builder.Default
    @Schema(
        title = "Whether the instance is preemptible",
        description = "Default: `false`."
    )
    @PluginProperty(group = "advanced")
    private Property<Boolean> preemptible = Property.ofValue(false);

    @Builder.Default
    @Schema(
        title = "Whether to wait for the instance to reach the `RUNNING` state before completing the task",
        description = "Default: `true`."
    )
    @PluginProperty(group = "execution")
    private Property<Boolean> waitUntilRunning = Property.ofValue(true);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var logger = runContext.logger();

        // gcpConnection() first: it fills projectId from the service account when it's not set.
        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn)) {
            var rProjectId = runContext.render(this.projectId).as(String.class).orElseThrow();
            var rZone = runContext.render(this.zone).as(String.class).orElseThrow();
            var rInstanceName = runContext.render(this.instanceName).as(String.class).orElseThrow();
            var rWaitUntilRunning = runContext.render(this.waitUntilRunning).as(Boolean.class).orElse(true);
            var rTimeout = runContext.render(this.timeout).as(Duration.class).orElse(DEFAULT_TIMEOUT);

            var instanceResource = this.buildInstanceResource(runContext, rZone, rInstanceName);

            logger.info("Creating Compute Engine instance '{}' in zone '{}'", rInstanceName, rZone);

            var compute = this.computeClient(conn);
            var operation = execute(compute.instances().insert(rProjectId, rZone, instanceResource), "create", rInstanceName);

            // killed mid-create? delete the half-built VM so it stops billing.
            this.onKill(() -> this.safelyDelete(runContext, rProjectId, rZone, rInstanceName));

            if (!rWaitUntilRunning) {
                // not waiting, so don't GET a VM that might not exist yet.
                return Output.builder()
                    .instanceName(rInstanceName)
                    .status("PROVISIONING")
                    .build();
            }

            this.awaitOperation(compute, rProjectId, rZone, operation, rTimeout, rInstanceName, "create");

            var instance = execute(compute.instances().get(rProjectId, rZone, rInstanceName), "create", rInstanceName);
            logger.info("Compute Engine instance '{}' is now '{}'", rInstanceName, instance.getStatus());

            return this.instanceOutput(instance);
        }
    }

    Instance buildInstanceResource(RunContext runContext, String zone, String instanceName) throws IllegalVariableEvaluationException {
        var rMachineType = runContext.render(this.machineType).as(String.class).orElseThrow();
        var rSourceImage = runContext.render(this.sourceImage).as(String.class).orElseThrow();

        var bootDisk = new AttachedDisk()
            .setBoot(true)
            .setAutoDelete(true)
            .setInitializeParams(this.buildDiskInitializeParams(runContext, zone, rSourceImage));

        var networkInterface = new NetworkInterface()
            .setAccessConfigs(List.of(new AccessConfig().setName("External NAT").setType("ONE_TO_ONE_NAT")));

        if (this.subnetworkName != null) {
            networkInterface.setSubnetwork(runContext.render(this.subnetworkName).as(String.class).orElseThrow());
        }

        // set the network only if the user gave one. with just a subnet, let GCP infer it (forcing the default
        // network over a custom-mode subnet gets rejected). nothing set means the default network.
        if (this.networkName != null) {
            networkInterface.setNetwork(runContext.render(this.networkName).as(String.class).orElseThrow());
        } else if (this.subnetworkName == null) {
            networkInterface.setNetwork(DEFAULT_NETWORK);
        }

        var instance = new Instance()
            .setName(instanceName)
            .setMachineType("zones/" + zone + "/machineTypes/" + rMachineType)
            .setDisks(List.of(bootDisk))
            .setNetworkInterfaces(List.of(networkInterface))
            .setScheduling(new Scheduling().setPreemptible(runContext.render(this.preemptible).as(Boolean.class).orElse(false)));

        if (this.tags != null) {
            var rTags = runContext.render(this.tags).asList(String.class);
            if (!rTags.isEmpty()) {
                instance.setTags(new Tags().setItems(rTags));
            }
        }

        var metadataItems = new ArrayList<Metadata.Items>();
        if (this.metadata != null) {
            runContext.render(this.metadata).asMap(String.class, String.class)
                .forEach((key, value) -> metadataItems.add(new Metadata.Items().setKey(key).setValue(value)));
        }
        if (this.startupScript != null) {
            var rStartupScript = runContext.render(this.startupScript).as(String.class).orElseThrow();
            metadataItems.add(new Metadata.Items().setKey("startup-script").setValue(rStartupScript));
        }
        if (!metadataItems.isEmpty()) {
            instance.setMetadata(new Metadata().setItems(metadataItems));
        }

        return instance;
    }

    private AttachedDiskInitializeParams buildDiskInitializeParams(RunContext runContext, String zone, String sourceImage) throws IllegalVariableEvaluationException {
        var params = new AttachedDiskInitializeParams().setSourceImage(sourceImage);

        if (this.diskSizeGb != null) {
            params.setDiskSizeGb(runContext.render(this.diskSizeGb).as(Integer.class).orElseThrow().longValue());
        }

        if (this.diskType != null) {
            params.setDiskType("zones/" + zone + "/diskTypes/" + runContext.render(this.diskType).as(String.class).orElseThrow());
        }

        return params;
    }
}

package io.kestra.plugin.gcp.compute;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.client.googleapis.services.AbstractGoogleClientRequest;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.compute.Compute;
import com.google.api.services.compute.model.AccessConfig;
import com.google.api.services.compute.model.Instance;
import com.google.api.services.compute.model.NetworkInterface;
import com.google.api.services.compute.model.Operation;
import com.google.auth.http.HttpCredentialsAdapter;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.services.ReadRetry;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.AccessLevel;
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
public abstract class AbstractComputeTask extends AbstractTask {

    protected static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(10);

    // Same curve as the gax LRO poller: 500ms, x1.5, capped at 20s.
    private static final long POLL_START_MILLIS = 500;
    private static final long POLL_MAX_MILLIS = 20_000;

    @NotNull
    @Schema(
        title = "The zone where the instance is located",
        description = "e.g. `us-central1-a`."
    )
    @PluginProperty(group = "main")
    protected Property<String> zone;

    @NotNull
    @Schema(
        title = "The name of the Compute Engine instance"
    )
    @PluginProperty(group = "main")
    protected Property<String> instanceName;

    @Builder.Default
    @Schema(
        title = "The maximum duration to wait for the operation to complete",
        description = "Default: `PT10M`. Hitting this timeout fails the task but does not cancel the in-flight GCP operation."
    )
    @PluginProperty(group = "execution")
    protected Property<Duration> timeout = Property.ofValue(DEFAULT_TIMEOUT);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicReference<Runnable> killable = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicBoolean isKilled = new AtomicBoolean(false);

    // Deadline of the operation being awaited, so each call can be capped to the time left. MAX_VALUE means none.
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @Builder.Default
    private final AtomicLong deadlineNanos = new AtomicLong(Long.MAX_VALUE);

    private long remainingMillis() {
        var deadline = deadlineNanos.get();
        return deadline == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(1, Duration.ofNanos(deadline - System.nanoTime()).toMillis());
    }

    protected Compute computeClient(GcpConnection conn) throws IOException, GeneralSecurityException {
        var transport = GcpClientProxy.httpTransport(conn);
        var credentialsAdapter = new HttpCredentialsAdapter(conn.credentials());

        return new Compute.Builder(transport, GsonFactory.getDefaultInstance(), request ->
        {
            credentialsAdapter.initialize(request);
            var left = remainingMillis();
            ReadRetry.apply(request, left);
            request.setConnectTimeout((int) Math.min(30000, left));
            request.setReadTimeout((int) Math.min(60000, left));
        })
            .setApplicationName("Kestra")
            .build();
    }

    protected static <T> T execute(AbstractGoogleClientRequest<T> request, String action, String instanceName) throws IOException {
        try {
            return request.execute();
        } catch (GoogleJsonResponseException e) {
            throw failure(e, action, instanceName);
        }
    }

    protected static IllegalStateException failure(GoogleJsonResponseException e, String action, String instanceName) {
        var message = e.getDetails() != null ? e.getDetails().getMessage() : e.getStatusMessage();
        return new IllegalStateException(
            "Failed to " + action + " instance '" + instanceName + "': HTTP " + e.getStatusCode() + " " + message,
            e
        );
    }

    // cleanup to run if the task is killed.
    protected void onKill(Runnable action) {
        this.killable.set(action);
        if (this.isKilled.get()) {
            action.run();
        }
    }

    // kill() comes from RunnableTask, which only the subclasses implement, so this covers them all.
    public void kill() {
        if (this.isKilled.compareAndSet(false, true)) {
            Optional.ofNullable(this.killable.get()).ifPresent(Runnable::run);
        }
    }

    protected void awaitOperation(Compute compute, String projectId, String zone, Operation operation, Duration timeout, String instanceName, String action)
        throws IOException, InterruptedException, TimeoutException {
        var deadline = System.nanoTime() + timeout.toNanos();
        var current = operation;
        var interval = POLL_START_MILLIS;
        deadlineNanos.set(deadline);
        try {
            while (!"DONE".equals(current.getStatus())) {
                if (System.nanoTime() - deadline >= 0) {
                    throw new TimeoutException("Timed out after " + timeout + " waiting to " + action + " instance '" + instanceName + "'.");
                }
                Thread.sleep(Math.min(interval, remainingMillis()));
                interval = Math.min(POLL_MAX_MILLIS, interval * 3 / 2);
                current = execute(compute.zoneOperations().get(projectId, zone, current.getName()), action, instanceName);
            }
        } finally {
            deadlineNanos.set(Long.MAX_VALUE);
        }

        checkOperationError(current);
    }

    protected void safelyStop(RunContext runContext, String projectId, String zone, String instanceName) {
        try {
            var conn = this.gcpConnection(runContext);
            try (var scope = GcpClientProxy.scope(conn)) {
                runContext.logger().warn("Task killed, stopping instance '{}' to stop billing", instanceName);
                execute(this.computeClient(conn).instances().stop(projectId, zone, instanceName), "stop", instanceName);
            }
        } catch (Exception e) {
            runContext.logger().warn("Could not stop instance '{}' on kill: {}", instanceName, e.getMessage());
        }
    }

    protected void safelyDelete(RunContext runContext, String projectId, String zone, String instanceName) {
        try {
            var conn = this.gcpConnection(runContext);
            try (var scope = GcpClientProxy.scope(conn)) {
                runContext.logger().warn("Task killed, deleting instance '{}' to stop billing", instanceName);
                execute(this.computeClient(conn).instances().delete(projectId, zone, instanceName), "delete", instanceName);
            }
        } catch (Exception e) {
            runContext.logger().warn("Could not delete instance '{}' on kill: {}", instanceName, e.getMessage());
        }
    }

    // compute ops don't throw on failure, they hand back an operation with the error inside.
    protected static void checkOperationError(Operation operation) {
        if (operation.getError() != null) {
            var errors = Optional.ofNullable(operation.getError().getErrors()).orElse(List.of());
            var message = errors.stream()
                .map(error -> error.getCode() + ": " + error.getMessage())
                .collect(Collectors.joining("; "));

            throw new IllegalStateException("Compute Engine operation failed: " + message);
        }
    }

    protected static String externalIp(Instance instance) {
        return Optional.ofNullable(instance.getNetworkInterfaces()).orElse(List.of()).stream()
            .flatMap(networkInterface -> Optional.ofNullable(networkInterface.getAccessConfigs()).orElse(List.of()).stream())
            .map(AccessConfig::getNatIP)
            .filter(ip -> ip != null && !ip.isEmpty())
            .findFirst()
            .orElse(null);
    }

    protected static String internalIp(Instance instance) {
        return Optional.ofNullable(instance.getNetworkInterfaces()).orElse(List.of()).stream()
            .map(NetworkInterface::getNetworkIP)
            .filter(ip -> ip != null && !ip.isEmpty())
            .findFirst()
            .orElse(null);
    }

    protected Output instanceOutput(Instance instance) {
        return Output.builder()
            .instanceName(instance.getName())
            .instanceId(instance.getId() == null ? null : instance.getId().toString())
            .status(instance.getStatus())
            .externalIp(externalIp(instance))
            .internalIp(internalIp(instance))
            .build();
    }

    @Getter
    @Builder
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The name of the instance")
        private String instanceName;

        @Schema(title = "The unique GCP instance ID")
        private String instanceId;

        @Schema(
            title = "The instance status after the operation",
            description = "e.g. `PROVISIONING`, `STAGING`, `RUNNING`, `STOPPING`, `TERMINATED`."
        )
        private String status;

        @Schema(
            title = "The instance's external (public) IP address, if any",
            description = "Typically `null` once an instance is stopped, since ephemeral external IPs are released on stop."
        )
        private String externalIp;

        @Schema(title = "The instance's internal (private) IP address")
        private String internalIp;
    }
}

package io.kestra.plugin.gcp.compute;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.google.api.services.compute.model.AccessConfig;
import com.google.api.services.compute.model.Instance;
import com.google.api.services.compute.model.NetworkInterface;
import com.google.api.services.compute.model.Operation;

import io.kestra.core.models.property.Property;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AbstractComputeTaskTest {

    private static Delete task() {
        return Delete.builder()
            .id("t")
            .type(Delete.class.getName())
            .zone(Property.ofValue("us-central1-a"))
            .instanceName(Property.ofValue("vm"))
            .build();
    }

    @Test
    void killRunsRegisteredActionOnce() {
        var task = task();
        var count = new AtomicInteger();
        task.onKill(count::incrementAndGet);

        task.kill();
        task.kill();

        assertThat(count.get(), is(1));
    }

    @Test
    void onKillRunsImmediatelyWhenAlreadyKilled() {
        var task = task();
        task.kill();

        var count = new AtomicInteger();
        task.onKill(count::incrementAndGet);

        assertThat(count.get(), is(1));
    }

    @Test
    void killWithoutRegisteredActionIsNoOp() {
        assertDoesNotThrow(() -> task().kill());
    }

    @Test
    void externalIpReturnsFirstNatIp() {
        var instance = new Instance().setNetworkInterfaces(
            List.of(
                new NetworkInterface()
                    .setNetworkIP("10.0.0.5")
                    .setAccessConfigs(List.of(new AccessConfig().setNatIP("34.1.2.3")))
            )
        );

        assertThat(AbstractComputeTask.externalIp(instance), is("34.1.2.3"));
        assertThat(AbstractComputeTask.internalIp(instance), is("10.0.0.5"));
    }

    @Test
    void externalIpIsNullWhenNoAccessConfig() {
        var instance = new Instance().setNetworkInterfaces(List.of(new NetworkInterface().setNetworkIP("10.0.0.5")));

        assertThat(AbstractComputeTask.externalIp(instance), is(nullValue()));
        assertThat(AbstractComputeTask.internalIp(instance), is("10.0.0.5"));
    }

    @Test
    void checkOperationErrorPassesWhenNoError() {
        var operation = new Operation().setStatus("DONE");

        AbstractComputeTask.checkOperationError(operation);
    }

    @Test
    void checkOperationErrorThrowsWhenOperationFailed() {
        var operation = new Operation().setError(
            new Operation.Error().setErrors(
                List.of(new Operation.Error.Errors().setCode("QUOTA_EXCEEDED").setMessage("Not enough quota"))
            )
        );

        var exception = assertThrows(IllegalStateException.class, () -> AbstractComputeTask.checkOperationError(operation));
        assertThat(exception.getMessage(), is("Compute Engine operation failed: QUOTA_EXCEEDED: Not enough quota"));
    }
}

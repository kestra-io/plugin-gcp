package io.kestra.plugin.gcp.bigtable;

import java.net.Proxy;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.bigtable.data.v2.stub.EnhancedBigtableStubSettings.DirectPathConfig;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
import io.kestra.plugin.gcp.shared.GcpProxy;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

@KestraTest
class BigtableProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static Trigger.BigtableClientFactory factory() {
        return Trigger.BigtableClientFactory.builder()
            .projectId(Property.ofValue("my-project"))
            .instanceId(Property.ofValue("my-instance"))
            .build();
    }

    @Test
    void shouldForceDirectPathOffWhenAProxyIsSet() throws Exception {
        var conn = new GcpConnection(
            GoogleCredentials.newBuilder().build(),
            null,
            null,
            new GcpProxy.Resolved(Proxy.Type.HTTP, "127.0.0.1", 3128, "qa", "pw")
        );

        var settings = factory().dataSettings(runContextFactory.of(Map.of()), conn);

        assertThat(settings.getStubSettings().getDirectPathConfig(), is(DirectPathConfig.FORCED_OFF));
    }

    @Test
    void shouldLeaveDirectPathAloneWithoutProxy() throws Exception {
        var conn = new GcpConnection(GoogleCredentials.newBuilder().build(), null);

        var settings = factory().dataSettings(runContextFactory.of(Map.of()), conn);

        assertThat(settings.getStubSettings().getDirectPathConfig(), is(not(DirectPathConfig.FORCED_OFF)));
    }
}

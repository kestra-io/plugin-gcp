package io.kestra.plugin.gcp;

import java.net.Proxy;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.TransportChannelProvider;

import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
import io.kestra.plugin.gcp.shared.GcpProxy;

import io.grpc.ManagedChannelBuilder;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GcpClientProxyTest {
    private static GcpConnection connection(Proxy.Type type) {
        return new GcpConnection(null, null, null, new GcpProxy.Resolved(type, "127.0.0.1", 3128, "qa", "pw"));
    }

    private static InstantiatingGrpcChannelProvider provider(AtomicInteger existingConfigurator) {
        return InstantiatingGrpcChannelProvider.newBuilder()
            .setEndpoint("pubsub.googleapis.com:443")
            .setChannelConfigurator(builder ->
            {
                existingConfigurator.incrementAndGet();
                return builder;
            })
            .build();
    }

    @Test
    void shouldReturnTheInputWithoutProxy() {
        TransportChannelProvider current = provider(new AtomicInteger());

        assertThat(GcpClientProxy.grpc(current, null), is(sameInstance(current)));
        assertThat(GcpClientProxy.grpc(current, new GcpConnection(null, null)), is(sameInstance(current)));
        assertThat(GcpClientProxy.httpJson(current, null), is(sameInstance(current)));
        assertThat(GcpClientProxy.proxyConfiguration(null), is(nullValue()));
        assertThat(GcpClientProxy.hasProxy(new GcpConnection(null, null)), is(false));
    }

    @Test
    void shouldKeepTheEndpointAndChainTheExistingConfigurator() {
        var existing = new AtomicInteger();

        var proxied = (InstantiatingGrpcChannelProvider) GcpClientProxy.grpc(provider(existing), connection(Proxy.Type.HTTP));

        assertThat(proxied.getEndpoint(), is("pubsub.googleapis.com:443"));
        assertThat(proxied.toBuilder().getChannelConfigurator(), is(notNullValue()));
        proxied.toBuilder().getChannelConfigurator().apply(ManagedChannelBuilder.forTarget("pubsub.googleapis.com:443"));
        assertThat(existing.get(), is(1));
    }

    @Test
    void shouldRejectSocksForGrpcWithTheClearMessage() {
        var current = provider(new AtomicInteger());

        var thrown = assertThrows(IllegalArgumentException.class, () -> GcpClientProxy.grpc(current, connection(Proxy.Type.SOCKS)));

        assertThat(thrown.getMessage(), containsString("proxy.type HTTP"));
        assertThat(thrown.getMessage(), not(containsString("pw")));
    }

    @Test
    void shouldRejectSocksForTheCoreHttpClient() {
        assertThrows(IllegalArgumentException.class, () -> GcpClientProxy.proxyConfiguration(connection(Proxy.Type.SOCKS)));
    }
}

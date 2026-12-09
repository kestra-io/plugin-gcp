package io.kestra.plugin.gcp;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.httpjson.InstantiatingHttpJsonChannelProvider;
import com.google.api.gax.rpc.ClientSettings;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.cloud.http.HttpTransportOptions;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
import io.kestra.plugin.gcp.shared.GcpGrpcProxy;

/**
 * Applies the resolved {@code proxy} to the transports of the Google clients. Every method returns its
 * input unchanged when the connection has no proxy, so tasks without a proxy behave as before.
 */
public final class GcpClientProxy {
    public static final String PROXY_TITLE = "Proxy";
    public static final String PROXY_DESCRIPTION = """
        Optional proxy used for the calls to Google, including the token calls.
        Set `address` and `port`. `type` can be omitted or set to `DIRECT`, in which case an `HTTP` proxy is used.
        `username` and `password` are sent with Basic authentication and only for an `HTTP` proxy. Use `{{ secret('PROXY_PASSWORD') }}` for the password.
        `SOCKS` (without credentials) is only supported by the REST-based services (Cloud Storage, BigQuery, Compute Engine, Dataflow); the gRPC-based services, `function.HttpFunction` and `rcs.*` require an `HTTP` proxy.
        An explicit proxy wins over the JVM proxy settings. The Google metadata server is never reached through the proxy.""";

    private GcpClientProxy() {
    }

    public static boolean hasProxy(GcpConnection conn) {
        return conn != null && conn.proxy() != null;
    }

    public static HttpTransportOptions httpTransportOptions(GcpConnection conn) {
        return HttpTransportOptions.newBuilder().setHttpTransportFactory(conn.transportFactory()).build();
    }

    /**
     * Keeps the endpoint, pool and channel configuration of {@code current}, and adds the proxy detector.
     * DirectPath is disabled because it would bypass the proxy.
     */
    public static TransportChannelProvider grpc(TransportChannelProvider current, GcpConnection conn) {
        if (!hasProxy(conn)) {
            return current;
        }
        var detector = GcpGrpcProxy.detector(conn.proxy());
        var builder = ((InstantiatingGrpcChannelProvider) current).toBuilder();
        var existing = builder.getChannelConfigurator();
        return builder
            .setAttemptDirectPath(false)
            .setChannelConfigurator(channel ->
            {
                var configured = existing == null ? channel : existing.apply(channel);
                return configured.proxyDetector(detector);
            })
            .build();
    }

    public static <B extends ClientSettings.Builder<?, ?>> B applyGrpc(B builder, GcpConnection conn) {
        if (hasProxy(conn)) {
            builder.setTransportChannelProvider(grpc(builder.getTransportChannelProvider(), conn));
        }
        return builder;
    }

    public static <B extends ClientSettings.Builder<?, ?>> B applyHttpJson(B builder, GcpConnection conn) {
        if (hasProxy(conn)) {
            builder.setTransportChannelProvider(httpJson(builder.getTransportChannelProvider(), conn));
        }
        return builder;
    }

    public static TransportChannelProvider httpJson(TransportChannelProvider current, GcpConnection conn) {
        if (!hasProxy(conn)) {
            return current;
        }
        return ((InstantiatingHttpJsonChannelProvider) current).toBuilder()
            .setHttpTransport(conn.transportFactory().create())
            .build();
    }

    /**
     * Null without a proxy, which is what the core {@code HttpConfiguration} expects.
     */
    public static ProxyConfiguration proxyConfiguration(GcpConnection conn) {
        return hasProxy(conn) ? conn.proxy().toProxyConfiguration() : null;
    }

    public static FixedCredentialsProvider credentials(GcpConnection conn) {
        return FixedCredentialsProvider.create(conn.credentials());
    }
}

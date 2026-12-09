package io.kestra.plugin.gcp.function;

import java.net.URI;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.gcp.TestKeys;
import io.kestra.plugin.gcp.TestProxy;
import io.kestra.plugin.gcp.shared.CredentialService;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

@KestraTest
class HttpFunctionProxyTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldSendTheCoreHttpClientThroughTheAuthenticatedProxy() throws Exception {
        try (var proxy = new TestProxy("qa", "s3cr3t-pw")) {
            var function = HttpFunction.builder()
                .id("t").type(HttpFunction.class.getName())
                .url(Property.ofValue("https://my-function.example.com/run"))
                .serviceAccount(TestKeys.serviceAccount("http://oauth2.invalid/token"))
                .proxy(
                    ProxyConfiguration.builder()
                        .address(Property.ofValue(proxy.host()))
                        .port(Property.ofValue(proxy.port()))
                        .username(Property.ofValue("qa"))
                        .password(Property.ofValue("s3cr3t-pw"))
                        .build()
                )
                .build();
            var runContext = runContextFactory.of(Map.of());
            var connection = CredentialService.connection(runContext, function);
            var configuration = function.httpConfiguration(runContext, connection);

            try (var client = new HttpClient(runContext, configuration)) {
                client.request(HttpRequest.builder().uri(URI.create("https://my-function.example.com/run")).method("GET").build(), String.class);
            } catch (Exception ignored) {
                // the proxy refuses the tunnel: only the authenticated CONNECT matters
            } finally {
                connection.transportFactory().close();
            }

            assertThat(proxy.sawAuthenticatedConnect("my-function.example.com:443"), is(true));
        }
    }

    @Test
    void shouldNotConfigureAProxyByDefault() throws Exception {
        var function = HttpFunction.builder()
            .id("t").type(HttpFunction.class.getName())
            .url(Property.ofValue("https://my-function.example.com/run"))
            .build();

        assertThat(function.httpConfiguration(runContextFactory.of(Map.of()), null).getProxy(), is(nullValue()));
    }
}

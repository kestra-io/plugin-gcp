package io.kestra.plugin.gcp.function;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.auth.oauth2.ExternalAccountCredentials;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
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
                .id("proxy-" + IdUtils.create()).type(HttpFunction.class.getName())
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
    void shouldSendTheImpersonationCallOfAnExternalAccountThroughTheProxy() throws Exception {
        try (var proxy = new TestProxy("qa", "s3cr3t-pw")) {
            var function = HttpFunction.builder()
                .id("proxy-" + IdUtils.create()).type(HttpFunction.class.getName())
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
            var connection = CredentialService.connection(runContextFactory.of(Map.of()), function);

            // The external account itself is served by a stub transport, so the only call that can reach the proxy is
            // the generateIdToken one made by the impersonated credentials.
            var externalAccount = ExternalAccountCredentials.fromStream(
                new ByteArrayInputStream(
                    JacksonMapper.ofJson().writeValueAsString(
                        Map.of(
                            "type", "external_account",
                            "audience", "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/pool/providers/provider",
                            "subject_token_type", "urn:ietf:params:oauth:token-type:jwt",
                            "token_url", "https://sts.example.com/v1/token",
                            "service_account_impersonation_url", "https://iamcredentials.example.com/v1/projects/-/serviceAccounts/sa@my-project.iam.gserviceaccount.com:generateAccessToken",
                            "credential_source", Map.of("file", subjectToken().toString())
                        )
                    ).getBytes(StandardCharsets.UTF_8)
                ),
                () -> stubExternalAccountTransport()
            );

            try {
                HttpFunction.idTokenProvider(externalAccount, List.of("https://www.googleapis.com/auth/cloud-platform"), connection.transportFactory())
                    .idTokenWithAudience("https://my-function.example.com/run", null);
            } catch (Exception ignored) {
                // the proxy refuses the tunnel: only the authenticated CONNECT matters
            } finally {
                connection.transportFactory().close();
            }

            assertThat(proxy.sawAuthenticatedConnect("iamcredentials.googleapis.com:443"), is(true));
        }
    }

    private Path subjectToken() throws Exception {
        var file = Files.createTempFile("subject-token", ".txt");
        Files.writeString(file, "subject-token");
        file.toFile().deleteOnExit();
        return file;
    }

    private static HttpTransport stubExternalAccountTransport() {
        return new MockHttpTransport() {
            @Override
            public LowLevelHttpRequest buildRequest(String method, String url) {
                return new MockLowLevelHttpRequest(url) {
                    @Override
                    public LowLevelHttpResponse execute() throws IOException {
                        var body = url.contains("sts.example.com")
                            ? "{\"access_token\":\"sts-token\",\"issued_token_type\":\"urn:ietf:params:oauth:token-type:access_token\",\"token_type\":\"Bearer\",\"expires_in\":3600}"
                            : "{\"accessToken\":\"impersonated-token\",\"expireTime\":\"2099-01-01T00:00:00Z\"}";
                        return new MockLowLevelHttpResponse().setContentType("application/json").setContent(body);
                    }
                };
            }
        };
    }

    @Test
    void shouldNotConfigureAProxyByDefault() throws Exception {
        var function = HttpFunction.builder()
            .id("proxy-" + IdUtils.create()).type(HttpFunction.class.getName())
            .url(Property.ofValue("https://my-function.example.com/run"))
            .build();

        assertThat(function.httpConfiguration(runContextFactory.of(Map.of()), null).getProxy(), is(nullValue()));
    }
}

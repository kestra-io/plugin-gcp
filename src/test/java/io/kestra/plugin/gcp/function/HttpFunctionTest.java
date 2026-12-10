package io.kestra.plugin.gcp.function;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.IdTokenProvider;
import com.google.auth.oauth2.ImpersonatedCredentials;

import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class HttpFunctionTest {
    private static final String GCP_FUNCTION_TEST_URL = "";
    @Inject
    private RunContextFactory runContextFactory;

    @Disabled("Disabled with CI/CD, to run the test provide a GCP Function URL")
    @EnabledIfEnvironmentVariable(named = "GOOGLE_APPLICATION_CREDENTIALS", matches = ".+")
    @Test
    void testAzureFunctionWithStringOutput() throws Exception {
        HttpFunction httpTrigger = HttpFunction.builder()
            .url(Property.ofValue(GCP_FUNCTION_TEST_URL + "?firstName=Bryan&name=Smith"))
            .httpMethod(Property.ofValue("GET"))
            .build();

        RunContext runContext = runContextFactory.of(Collections.emptyMap());

        HttpFunction.Output functionOutput = httpTrigger.run(runContext);

        JsonNode objectResult = (JsonNode) functionOutput.getResponseBody();
        assertThat(objectResult.get("firstName").asText(), is("Bryan"));
        assertThat(objectResult.get("name").asText(), is("Smith"));
    }

    @Test
    void readIdleTimeoutDefaultsToMaxDurationDefault() throws Exception {
        HttpFunction task = HttpFunction.builder()
            .url(Property.ofValue("https://my-function.europe-west9.run.app"))
            .httpMethod(Property.ofValue("GET"))
            .build();

        assertThat(readIdleTimeout(task, Collections.emptyMap()), is(Duration.ofMinutes(60)));
    }

    @Test
    void readIdleTimeoutUsesMaxDuration() throws Exception {
        HttpFunction task = HttpFunction.builder()
            .url(Property.ofValue("https://my-function.europe-west9.run.app"))
            .httpMethod(Property.ofValue("GET"))
            .maxDuration(Property.ofValue(Duration.ofMinutes(5)))
            .build();

        assertThat(readIdleTimeout(task, Collections.emptyMap()), is(Duration.ofMinutes(5)));
    }

    @Test
    void readIdleTimeoutUsesRenderedMaxDuration() throws Exception {
        HttpFunction task = HttpFunction.builder()
            .url(Property.ofValue("https://my-function.europe-west9.run.app"))
            .httpMethod(Property.ofValue("GET"))
            .maxDuration(Property.ofExpression("{{ timeout }}"))
            .build();

        assertThat(readIdleTimeout(task, Map.of("timeout", "PT2M30S")), is(Duration.ofSeconds(150)));
    }

    @Test
    void shouldMintIdTokenThroughImpersonatedServiceAccountWhenCredentialsAreExternalAccount() throws Exception {
        GoogleCredentials credentials = externalAccountCredentials("unit-test@my-project.iam.gserviceaccount.com");

        IdTokenProvider provider = HttpFunction.idTokenProvider(credentials, List.of("https://www.googleapis.com/auth/cloud-platform"), null);

        assertThat(provider, instanceOf(ImpersonatedCredentials.class));
        assertThat(((ImpersonatedCredentials) provider).getAccount(), is("unit-test@my-project.iam.gserviceaccount.com"));
    }

    @Test
    void shouldRejectExternalAccountWithoutImpersonatedServiceAccount() throws Exception {
        GoogleCredentials credentials = externalAccountCredentials(null);
        List<String> scopes = List.of("https://www.googleapis.com/auth/cloud-platform");

        assertThrows(IllegalArgumentException.class, () -> HttpFunction.idTokenProvider(credentials, scopes, null));
    }

    private static GoogleCredentials externalAccountCredentials(String serviceAccount) throws Exception {
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("type", "external_account");
        json.put("audience", "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/pool/providers/provider");
        json.put("subject_token_type", "urn:ietf:params:oauth:token-type:jwt");
        json.put("token_url", "https://sts.googleapis.com/v1/token");
        json.put("credential_source", Map.of("file", "/nonexistent/token"));
        if (serviceAccount != null) {
            json.put("service_account_impersonation_url", "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/" + serviceAccount + ":generateAccessToken");
        }

        byte[] bytes = JacksonMapper.ofJson().writeValueAsString(json).getBytes(StandardCharsets.UTF_8);
        return GoogleCredentials.fromStream(new ByteArrayInputStream(bytes));
    }

    private Duration readIdleTimeout(HttpFunction task, Map<String, Object> variables) throws Exception {
        RunContext runContext = runContextFactory.of(variables);
        HttpConfiguration configuration = task.httpConfiguration(runContext, null);

        return runContext.render(configuration.getTimeout().getReadIdleTimeout()).as(Duration.class).orElseThrow();
    }
}

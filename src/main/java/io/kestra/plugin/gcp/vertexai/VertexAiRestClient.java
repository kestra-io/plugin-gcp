package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.client.http.ByteArrayContent;
import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequestFactory;
import com.google.api.client.http.HttpResponseException;
import com.google.auth.http.HttpCredentialsAdapter;

import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.services.ReadRetry;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

// Plain REST client for the Vertex AI regional endpoint, used instead of the ~35 MB aiplatform gRPC SDK.
final class VertexAiRestClient {
    // The region is a flow property placed in the host name, so it must not be able to redirect the OAuth token.
    static final Pattern REGION_PATTERN = Pattern.compile("^[a-z]+(-[a-z]+)*[0-9]+$");

    private static final ObjectMapper MAPPER = JacksonMapper.ofJson();
    private static final Duration OPERATION_POLL_INTERVAL = Duration.ofSeconds(2);
    private static final Duration OPERATION_TIMEOUT = Duration.ofMinutes(5);

    private final HttpRequestFactory requestFactory;
    private final String baseUrl;

    VertexAiRestClient(HttpRequestFactory requestFactory, String baseUrl) {
        this.requestFactory = requestFactory;
        this.baseUrl = baseUrl;
    }

    static VertexAiRestClient of(GcpConnection conn, String region) throws IOException, GeneralSecurityException {
        if (region == null || !REGION_PATTERN.matcher(region).matches()) {
            throw new IllegalArgumentException("Property 'region' must be a valid GCP region (e.g., 'us-central1', 'europe-west1'), got: '" + region + "'");
        }

        var credentialsAdapter = new HttpCredentialsAdapter(conn.credentials());
        var factory = GcpClientProxy.httpTransport(conn).createRequestFactory(request ->
        {
            credentialsAdapter.initialize(request);
            ReadRetry.apply(request);
            request.setConnectTimeout(30_000);
            request.setReadTimeout(300_000);
        });

        return new VertexAiRestClient(factory, "https://" + region + "-aiplatform.googleapis.com");
    }

    // Same resolution as the Vertex AI SDK: a bare model name lives under the Google publisher.
    static String modelResource(String projectId, String region, String modelName) {
        if (projectId == null || projectId.isBlank()) {
            throw new IllegalArgumentException("Property 'projectId' is required or must be configured in credentials");
        }
        if (modelName.startsWith("projects/")) {
            return modelName;
        }
        var prefix = "projects/" + projectId + "/locations/" + region + "/";
        return modelName.contains("/") ? prefix + modelName : prefix + "publishers/google/models/" + modelName;
    }

    // `path` is a full resource path such as `projects/p/locations/l/customJobs`, with an optional `:verb` suffix.
    JsonNode post(String path, Object body) throws IOException {
        return execute("POST", path, body);
    }

    JsonNode get(String path) throws IOException {
        return execute("GET", path, null);
    }

    JsonNode delete(String path) throws IOException {
        return execute("DELETE", path, null);
    }

    // Long running operations returned by delete: poll until done and surface the operation error if any.
    void awaitOperation(JsonNode operation, String description) throws IOException, InterruptedException, TimeoutException {
        var deadline = System.nanoTime() + OPERATION_TIMEOUT.toNanos();
        var current = operation;
        while (!current.path("done").asBoolean(false)) {
            if (System.nanoTime() - deadline >= 0) {
                throw new TimeoutException("Timed out after " + OPERATION_TIMEOUT + " waiting to " + description + ".");
            }
            Thread.sleep(OPERATION_POLL_INTERVAL.toMillis());
            current = get(current.path("name").asText());
        }

        if (current.hasNonNull("error")) {
            throw new IllegalStateException("Failed to " + description + ": " + current.path("error").path("message").asText("unknown error"));
        }
    }

    private JsonNode execute(String method, String path, Object body) throws IOException {
        var url = new GenericUrl(baseUrl + "/v1/" + path);
        var content = body == null ? null : ByteArrayContent.fromString("application/json", MAPPER.writeValueAsString(body));

        try {
            var request = switch (method) {
                case "POST" -> requestFactory.buildPostRequest(url, content);
                case "DELETE" -> requestFactory.buildDeleteRequest(url);
                default -> requestFactory.buildGetRequest(url);
            };

            var response = request.execute();
            try {
                var raw = response.parseAsString();
                if (raw == null || raw.isBlank()) {
                    throw new IllegalStateException("Empty response from Vertex AI API for " + method + " /v1/" + path + ", retry or check the service status.");
                }
                return MAPPER.readTree(raw);
            } finally {
                response.disconnect();
            }
        } catch (HttpResponseException e) {
            throw new IllegalStateException(
                "Vertex AI API call " + method + " /v1/" + path + " failed with HTTP " + e.getStatusCode() + ": " + errorMessage(e),
                e
            );
        }
    }

    private static String errorMessage(HttpResponseException e) {
        try {
            var message = MAPPER.readTree(e.getContent()).path("error").path("message").asText(null);
            if (message != null) {
                return message;
            }
        } catch (Exception ignored) {
            // body is not the standard Google error JSON
        }
        return e.getStatusMessage();
    }
}

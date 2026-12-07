package io.kestra.plugin.gcp.fcm;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.sun.net.httpserver.HttpServer;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;

import jakarta.inject.Inject;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;

@KestraTest
class SendMessageTest {
    @Inject
    private RunContextFactory runContextFactory;

    private HttpServer server;
    private String baseUrl;
    private final AtomicReference<String> capturedPath = new AtomicReference<>();
    private final AtomicReference<String> capturedAuth = new AtomicReference<>();
    private final AtomicReference<String> capturedBody = new AtomicReference<>();

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext("/", exchange ->
        {
            capturedPath.set(exchange.getRequestURI().getPath());
            capturedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            capturedBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));

            byte[] response = "{\"name\":\"projects/my-project/messages/0:123456\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        server.start();
        baseUrl = "http://localhost:" + server.getAddress().getPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void shouldThrowWhenNoTargetSpecified() {
        RunContext runContext = runContextFactory.of();
        SendMessage task = SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .title(Property.ofValue("Hello"))
            .build();

        assertThatThrownBy(() -> task.run(runContext))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Exactly one of 'token', 'topic', or 'condition'");
    }

    @Test
    void shouldThrowWhenMultipleTargetsSpecified() {
        RunContext runContext = runContextFactory.of();
        SendMessage task = SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .token(Property.ofValue("device-token"))
            .topic(Property.ofValue("alerts"))
            .build();

        assertThatThrownBy(() -> task.run(runContext))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Exactly one of 'token', 'topic', or 'condition'");
    }

    @Test
    void shouldSendNotificationToToken() throws Exception {
        RunContext runContext = runContextFactory.of();
        SendMessage task = Mockito.spy(
            SendMessage.builder()
                .projectId(Property.ofValue("my-project"))
                .token(Property.ofValue("device-token-123"))
                .title(Property.ofValue("Deploy"))
                .body(Property.ofValue("Release v1.0"))
                .data(Property.ofValue(Map.of("env", "prod")))
                .validateOnly(Property.ofValue(true))
                .baseUrl(baseUrl)
                .build()
        );
        Mockito.doReturn("test-access-token").when(task).getAccessToken(any());

        SendMessage.Output output = task.run(runContext);

        assertThat(output.getMessageId()).isEqualTo("projects/my-project/messages/0:123456");
        assertThat(capturedPath.get()).isEqualTo("/v1/projects/my-project/messages:send");
        assertThat(capturedAuth.get()).isEqualTo("Bearer test-access-token");

        Map<String, Object> body = JacksonMapper.toMap(capturedBody.get());
        assertThat(body.get("validate_only")).isEqualTo(true);
        @SuppressWarnings("unchecked")
        Map<String, Object> message = (Map<String, Object>) body.get("message");
        assertThat(message.get("token")).isEqualTo("device-token-123");
    }

    @Test
    void shouldSendNotificationToTopic() throws Exception {
        RunContext runContext = runContextFactory.of();
        SendMessage task = Mockito.spy(
            SendMessage.builder()
                .projectId(Property.ofValue("my-project"))
                .topic(Property.ofValue("alerts"))
                .title(Property.ofValue("Alert"))
                .body(Property.ofValue("CPU high"))
                .baseUrl(baseUrl)
                .build()
        );
        Mockito.doReturn("test-access-token").when(task).getAccessToken(any());

        SendMessage.Output output = task.run(runContext);

        assertThat(output.getMessageId()).isEqualTo("projects/my-project/messages/0:123456");
        Map<String, Object> body = JacksonMapper.toMap(capturedBody.get());
        @SuppressWarnings("unchecked")
        Map<String, Object> message = (Map<String, Object>) body.get("message");
        assertThat(message.get("topic")).isEqualTo("alerts");
    }
}

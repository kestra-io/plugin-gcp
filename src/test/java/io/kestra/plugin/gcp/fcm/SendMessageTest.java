package io.kestra.plugin.gcp.fcm;

import java.util.Map;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;

import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;

import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;

@KestraTest
class SendMessageTest {
    @Inject
    private RunContextFactory runContextFactory;

    private WireMockServer wireMock;

    @BeforeEach
    void setUp() {
        wireMock = new WireMockServer(WireMockConfiguration.wireMockConfig().dynamicPort());
        wireMock.start();
    }

    @AfterEach
    void tearDown() {
        if (wireMock != null) {
            wireMock.stop();
        }
    }

    @Test
    void shouldThrowWhenNoTargetSpecified() {
        var runContext = runContextFactory.of();
        var task = SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .title(Property.ofValue("Hello"))
            .build();

        assertThatThrownBy(() -> task.run(runContext))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Exactly one of 'token', 'topic', or 'condition'");
    }

    @Test
    void shouldThrowWhenMultipleTargetsSpecified() {
        var runContext = runContextFactory.of();
        var task = SendMessage.builder()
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
        wireMock.stubFor(
            post(urlEqualTo("/v1/projects/my-project/messages:send"))
                .willReturn(okJson("{\"name\":\"projects/my-project/messages/0:123456\"}"))
        );

        var runContext = runContextFactory.of();
        var task = Mockito.spy(SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .token(Property.ofValue("device-token-123"))
            .title(Property.ofValue("Deploy"))
            .body(Property.ofValue("Release v1.0"))
            .data(Property.ofValue(Map.of("env", "prod")))
            .validateOnly(Property.ofValue(true))
            .baseUrl(wireMock.baseUrl())
            .build());
        Mockito.doReturn(new SendMessage.FcmConnection("my-project", "test-access-token"))
            .when(task).resolveConnection(any(RunContext.class));

        var output = task.run(runContext);

        assertThat(output.getMessageId()).isEqualTo("projects/my-project/messages/0:123456");
        wireMock.verify(
            postRequestedFor(urlEqualTo("/v1/projects/my-project/messages:send"))
                .withHeader("Authorization", equalTo("Bearer test-access-token"))
                .withRequestBody(matchingJsonPath("$.validate_only", equalTo("true")))
                .withRequestBody(matchingJsonPath("$.message.token", equalTo("device-token-123")))
        );
    }

    @Test
    void shouldSendNotificationToTopicWithRenderedExpression() throws Exception {
        wireMock.stubFor(
            post(urlEqualTo("/v1/projects/my-project/messages:send"))
                .willReturn(okJson("{\"name\":\"projects/my-project/messages/0:789\"}"))
        );

        var runContext = runContextFactory.of();
        var task = Mockito.spy(SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .topic(Property.ofExpression("{{ 'alerts' }}"))
            .title(Property.ofValue("Alert"))
            .body(Property.ofValue("CPU high"))
            .baseUrl(wireMock.baseUrl())
            .build());
        Mockito.doReturn(new SendMessage.FcmConnection("my-project", "test-access-token"))
            .when(task).resolveConnection(any(RunContext.class));

        var output = task.run(runContext);

        assertThat(output.getMessageId()).isEqualTo("projects/my-project/messages/0:789");
        wireMock.verify(
            postRequestedFor(urlEqualTo("/v1/projects/my-project/messages:send"))
                .withRequestBody(matchingJsonPath("$.message.topic", equalTo("alerts")))
        );
    }

    @Test
    void shouldSendNotificationToCondition() throws Exception {
        wireMock.stubFor(
            post(urlEqualTo("/v1/projects/my-project/messages:send"))
                .willReturn(okJson("{\"name\":\"projects/my-project/messages/0:cond\"}"))
        );

        var runContext = runContextFactory.of();
        var task = Mockito.spy(SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .condition(Property.ofValue("'TopicA' in topics && 'TopicB' in topics"))
            .title(Property.ofValue("Condition Alert"))
            .baseUrl(wireMock.baseUrl())
            .build());
        Mockito.doReturn(new SendMessage.FcmConnection("my-project", "test-access-token"))
            .when(task).resolveConnection(any(RunContext.class));

        var output = task.run(runContext);

        assertThat(output.getMessageId()).isEqualTo("projects/my-project/messages/0:cond");
        wireMock.verify(
            postRequestedFor(urlEqualTo("/v1/projects/my-project/messages:send"))
                .withRequestBody(matchingJsonPath("$.message.condition", equalTo("'TopicA' in topics && 'TopicB' in topics")))
        );
    }

    @Test
    void shouldTranslateFcmErrorResponse() throws Exception {
        wireMock.stubFor(
            post(urlEqualTo("/v1/projects/my-project/messages:send"))
                .willReturn(aResponse().withStatus(404).withBody("{\"error\":{\"status\":\"NOT_FOUND\",\"message\":\"Requested entity was not found.\"}}"))
        );

        var runContext = runContextFactory.of();
        var task = Mockito.spy(SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .token(Property.ofValue("unregistered-token"))
            .title(Property.ofValue("Test"))
            .baseUrl(wireMock.baseUrl())
            .build());
        Mockito.doReturn(new SendMessage.FcmConnection("my-project", "test-access-token"))
            .when(task).resolveConnection(any(RunContext.class));

        assertThatThrownBy(() -> task.run(runContext))
            .isInstanceOf(HttpClientResponseException.class)
            .hasMessageContaining("404")
            .hasMessageContaining("NOT_FOUND");
    }

    @Test
    void shouldThrowOnEmptyResponseBody() throws Exception {
        wireMock.stubFor(
            post(urlEqualTo("/v1/projects/my-project/messages:send"))
                .willReturn(aResponse().withStatus(200).withBody(""))
        );

        var runContext = runContextFactory.of();
        var task = Mockito.spy(SendMessage.builder()
            .projectId(Property.ofValue("my-project"))
            .token(Property.ofValue("device-token"))
            .title(Property.ofValue("Test"))
            .baseUrl(wireMock.baseUrl())
            .build());
        Mockito.doReturn(new SendMessage.FcmConnection("my-project", "test-access-token"))
            .when(task).resolveConnection(any(RunContext.class));

        assertThatThrownBy(() -> task.run(runContext))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("Empty response from FCM API");
    }
}

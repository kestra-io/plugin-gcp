package io.kestra.plugin.gcp.fcm;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonIgnore;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientResponseException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode(callSuper = true)
@Getter
@NoArgsConstructor
@Schema(
    title = "Send a Firebase Cloud Messaging (FCM) notification",
    description = """
        Sends a push notification or data message to a device token, topic, or condition using the FCM v1 HTTP API and GCP service account credentials.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Send a push notification to a device token",
            full = true,
            code = """
                id: fcm_send_token
                namespace: company.team

                inputs:
                  - id: device_token
                    type: STRING
                    defaults: "your-device-registration-token"

                tasks:
                  - id: send_notification
                    type: io.kestra.plugin.gcp.fcm.SendMessage
                    projectId: my-firebase-project
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT') }}"
                    token: "{{ inputs.device_token }}"
                    title: "Deployment Complete"
                    body: "Version 2.1.0 is now live."
                    data:
                      environment: production
                """
        ),
        @Example(
            title = "Send a notification to a topic",
            full = true,
            code = """
                id: fcm_send_topic
                namespace: company.team

                tasks:
                  - id: send_topic_alert
                    type: io.kestra.plugin.gcp.fcm.SendMessage
                    projectId: my-firebase-project
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT') }}"
                    topic: "alerts"
                    title: "System Alert"
                    body: "High CPU usage detected on worker-01."
                """
        )
    }
)
public class SendMessage extends AbstractTask implements RunnableTask<SendMessage.Output> {

    @Schema(
        title = "Registration token of the target device",
        description = """
            Target device registration token.
            Exactly one of `token`, `topic`, or `condition` must be specified.
            """
    )
    @PluginProperty(group = "main")
    private Property<String> token;

    @Schema(
        title = "Topic name to send the message to (without `/topics/` prefix)",
        description = """
            Target FCM topic name without the `/topics/` prefix.
            Exactly one of `token`, `topic`, or `condition` must be specified.
            """
    )
    @PluginProperty(group = "main")
    private Property<String> topic;

    @Schema(
        title = "Condition expression to target multiple topics",
        description = """
            Boolean condition expression targeting multiple topics (e.g. `"'TopicA' in topics && 'TopicB' in topics"`).
            Exactly one of `token`, `topic`, or `condition` must be specified.
            """
    )
    @PluginProperty(group = "main")
    private Property<String> condition;

    @Schema(title = "Notification title")
    @PluginProperty(group = "main")
    private Property<String> title;

    @Schema(title = "Notification body text")
    @PluginProperty(group = "main")
    private Property<String> body;

    @Schema(title = "URL of an image to display in the notification")
    @PluginProperty(group = "advanced")
    private Property<String> image;

    @Schema(title = "Custom key-value data payload")
    @PluginProperty(group = "advanced")
    private Property<Map<String, String>> data;

    @Schema(
        title = "Android-specific notification configuration",
        description = """
            Optional Android-specific options matching the FCM v1 `AndroidConfig` object (e.g. `{"priority": "HIGH", "ttl": "3600s"}`).
            See the [FCM v1 Message reference](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages#androidconfig).
            """
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> android;

    @Schema(
        title = "Apple Push Notification service (APNs) configuration",
        description = """
            Optional APNs-specific options matching the FCM v1 `ApnsConfig` object (e.g. `{"headers": {"apns-priority": "10"}}`).
            See the [FCM v1 Message reference](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages#apnsconfig).
            """
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> apns;

    @Schema(
        title = "Webpush-specific configuration",
        description = """
            Optional Webpush-specific options matching the FCM v1 `WebpushConfig` object (e.g. `{"headers": {"Urgency": "high"}}`).
            See the [FCM v1 Message reference](https://firebase.google.com/docs/reference/fcm/rest/v1/projects.messages#webpushconfig).
            """
    )
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> webpush;

    @Schema(
        title = "Validate the message without actually sending it",
        description = """
            When `true`, the FCM API validates the request without delivering the notification. Defaults to `false`.
            """
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> validateOnly = Property.ofValue(false);

    @Builder.Default
    @Getter(AccessLevel.NONE)
    @JsonIgnore
    protected String baseUrl = "https://fcm.googleapis.com";

    @Override
    public Property<List<String>> getScopes() {
        return Property.ofValue(Collections.singletonList("https://www.googleapis.com/auth/firebase.messaging"));
    }

    protected record FcmConnection(String projectId, String accessToken) {
    }

    protected FcmConnection resolveConnection(RunContext runContext) throws Exception {
        var connection = CredentialService.connection(runContext, this);
        var rProjectId = runContext.render(connection.projectId()).as(String.class).orElse(null);
        var accessToken = connection.credentials().refreshAccessToken().getTokenValue();
        return new FcmConnection(rProjectId, accessToken);
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rToken = runContext.render(this.token).as(String.class).orElse(null);
        var rTopic = runContext.render(this.topic).as(String.class).orElse(null);
        var rCondition = runContext.render(this.condition).as(String.class).orElse(null);

        var targetCount = (rToken != null && !rToken.isBlank() ? 1 : 0)
            + (rTopic != null && !rTopic.isBlank() ? 1 : 0)
            + (rCondition != null && !rCondition.isBlank() ? 1 : 0);

        if (targetCount != 1) {
            throw new IllegalArgumentException("Exactly one of 'token', 'topic', or 'condition' must be specified.");
        }

        var message = new HashMap<String, Object>();
        if (rToken != null && !rToken.isBlank()) {
            message.put("token", rToken);
        } else if (rTopic != null && !rTopic.isBlank()) {
            message.put("topic", rTopic);
        } else {
            message.put("condition", rCondition);
        }

        var rTitle = runContext.render(this.title).as(String.class).orElse(null);
        var rBody = runContext.render(this.body).as(String.class).orElse(null);
        var rImage = runContext.render(this.image).as(String.class).orElse(null);

        if (rTitle != null || rBody != null || rImage != null) {
            var notification = new HashMap<String, Object>();
            if (rTitle != null) {
                notification.put("title", rTitle);
            }
            if (rBody != null) {
                notification.put("body", rBody);
            }
            if (rImage != null) {
                notification.put("image", rImage);
            }
            message.put("notification", notification);
        }

        var rData = runContext.render(this.data).asMap(String.class, String.class);
        if (!rData.isEmpty()) {
            message.put("data", rData);
        }

        var rAndroid = runContext.render(this.android).asMap(String.class, Object.class);
        if (!rAndroid.isEmpty()) {
            message.put("android", rAndroid);
        }

        var rApns = runContext.render(this.apns).asMap(String.class, Object.class);
        if (!rApns.isEmpty()) {
            message.put("apns", rApns);
        }

        var rWebpush = runContext.render(this.webpush).asMap(String.class, Object.class);
        if (!rWebpush.isEmpty()) {
            message.put("webpush", rWebpush);
        }

        var rValidateOnly = runContext.render(this.validateOnly).as(Boolean.class).orElse(false);
        var payload = new HashMap<String, Object>();
        payload.put("message", message);
        if (rValidateOnly) {
            payload.put("validate_only", true);
        }

        var connection = resolveConnection(runContext);
        if (connection.projectId() == null || connection.projectId().isBlank()) {
            throw new IllegalArgumentException("projectId could not be resolved from task configuration or GCP credentials.");
        }

        var encodedProjectId = URLEncoder.encode(connection.projectId(), StandardCharsets.UTF_8);
        var targetUrl = this.baseUrl + "/v1/projects/" + encodedProjectId + "/messages:send";

        try (
            var client = new HttpClient(
                runContext,
                HttpConfiguration.builder()
                    .timeout(
                        TimeoutConfiguration.builder()
                            .readIdleTimeout(Property.ofValue(Duration.ofSeconds(60)))
                            .build()
                    )
                    .build()
            )
        ) {
            var request = HttpRequest.builder()
                .uri(new URI(targetUrl))
                .method("POST")
                .addHeader("Authorization", "Bearer " + connection.accessToken())
                .body(HttpRequest.JsonRequestBody.builder().content(payload).build())
                .build();

            var response = client.request(request, String.class);
            var responseBodyStr = response.getBody();
            if (responseBodyStr == null || responseBodyStr.isBlank()) {
                throw new IllegalStateException("Empty response from FCM API.");
            }

            var responseBody = JacksonMapper.toMap(responseBodyStr);
            var messageId = (String) responseBody.get("name");

            return Output.builder()
                .messageId(messageId)
                .build();
        } catch (HttpClientResponseException e) {
            var errorResponse = e.getResponse();
            var code = errorResponse != null && errorResponse.getStatus() != null ? errorResponse.getStatus().getCode() : -1;
            var rawBody = errorResponse != null ? errorResponse.getBody() : null;
            var errorBody = rawBody instanceof byte[] bytes
                ? new String(bytes, StandardCharsets.UTF_8)
                : (rawBody != null ? String.valueOf(rawBody) : "<empty>");
            throw new HttpClientResponseException(
                "FCM API request failed with status code " + code + ". Response body: " + errorBody,
                errorResponse,
                e
            );
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The identifier of the message sent, returned by FCM")
        private final String messageId;
    }
}

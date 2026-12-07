package io.kestra.plugin.gcp.fcm;

import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonIgnore;

import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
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
    description = "Sends a push notification or data message to a device token, topic, or condition using the FCM v1 HTTP API and GCP service account credentials."
)
@Plugin(
    examples = {
        @Example(
            title = "Send a push notification to a device token",
            full = true,
            code = """
                id: fcm_send_token
                namespace: company.team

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

    @Schema(title = "Registration token of the target device")
    @PluginProperty(group = "main")
    private Property<String> token;

    @Schema(title = "Topic name to send the message to (without /topics/ prefix)")
    @PluginProperty(group = "main")
    private Property<String> topic;

    @Schema(title = "Condition expression to target multiple topics (e.g. \"'TopicA' in topics && 'TopicB' in topics\")")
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

    @Schema(title = "Android-specific notification configuration")
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> android;

    @Schema(title = "Apple Push Notification service (APNs) configuration")
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> apns;

    @Schema(title = "Webpush-specific configuration")
    @PluginProperty(group = "advanced")
    private Property<Map<String, Object>> webpush;

    @Schema(title = "Validate the message without actually sending it")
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

    protected String getAccessToken(RunContext runContext) throws Exception {
        return this.credentials(runContext)
            .refreshAccessToken()
            .getTokenValue();
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rProjectId = runContext.render(this.projectId).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("projectId is required."));

        var rToken = runContext.render(this.token).as(String.class).orElse(null);
        var rTopic = runContext.render(this.topic).as(String.class).orElse(null);
        var rCondition = runContext.render(this.condition).as(String.class).orElse(null);

        int targetCount = (rToken != null && !rToken.isBlank() ? 1 : 0)
            + (rTopic != null && !rTopic.isBlank() ? 1 : 0)
            + (rCondition != null && !rCondition.isBlank() ? 1 : 0);

        if (targetCount != 1) {
            throw new IllegalArgumentException("Exactly one of 'token', 'topic', or 'condition' must be specified.");
        }

        Map<String, Object> message = new HashMap<>();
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
            Map<String, Object> notification = new HashMap<>();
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
        Map<String, Object> payload = new HashMap<>();
        payload.put("message", message);
        if (rValidateOnly) {
            payload.put("validate_only", true);
        }

        var accessToken = getAccessToken(runContext);
        var targetUrl = this.baseUrl + "/v1/projects/" + rProjectId + "/messages:send";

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
                .addHeader("Authorization", "Bearer " + accessToken)
                .body(HttpRequest.JsonRequestBody.builder().content(payload).build())
                .build();

            var response = client.request(request, String.class);
            var responseBody = JacksonMapper.toMap(response.getBody());
            var messageId = (String) responseBody.get("name");

            return Output.builder()
                .messageId(messageId)
                .build();
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The identifier of the message sent, returned by FCM")
        private final String messageId;
    }
}

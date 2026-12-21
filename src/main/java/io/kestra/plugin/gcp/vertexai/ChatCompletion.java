package io.kestra.plugin.gcp.vertexai;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Generate chat completions with Vertex AI",
    description = "Produces chat-style responses using the configured Vertex model and generation parameters."
)
@Plugin(
    examples = {
        @Example(
            title = "Chat completion using the Vertex AI Gemini API",
            full = true,
            code = """
                id: gcp_vertexai_chat_completion
                namespace: company.team

                tasks:
                  - id: chat_completion
                    type: io.kestra.plugin.gcp.vertexai.ChatCompletion
                    region: us-central1
                    projectId: my-project
                    messages:
                      - content: Please tell me a joke that talks about sport
                """
        )
    },
    metrics = {
        @Metric(
            name = "candidate.token.count",
            type = Counter.TYPE,
            description = "Number of tokens in the candidate response."
        ),
        @Metric(
            name = "prompt.token.count",
            type = Counter.TYPE,
            description = "Number of tokens in the prompt."
        ),
        @Metric(
            name = "total.token.count",
            type = Counter.TYPE,
            description = "Total number of tokens (prompt + candidate)."
        ),
        @Metric(
            name = "serialized.size",
            type = Counter.TYPE,
            unit = "bytes",
            description = "Size of the serialized metadata."
        )
    }
)
public class ChatCompletion extends AbstractGenerativeAi implements RunnableTask<ChatCompletion.Output> {

    @PluginProperty(dynamic = true, group = "deprecated")
    @Schema(
        title = "For backward compatibility, since migration to Gemini LLM this property will be the first message to be send to the chat"
    )
    @Deprecated
    private String context;

    @PluginProperty(dynamic = true, group = "deprecated")
    @Schema(
        title = "This property is not used anymore since migration to Gemini LLM"
    )
    @Deprecated
    private List<Example> examples;

    @PluginProperty(dynamic = true, group = "main")
    @Schema(
        title = "Chat messages",
        description = "Messages appear in chronological order: oldest first, newest last. When the history of messages causes the input to exceed the maximum length, the oldest messages are removed until the entire prompt is within the allowed limit."
    )
    @NotEmpty
    private List<Message> messages;

    @PluginProperty(dynamic = true, group = "destination")
    @Schema(
        title = "Conversation history provided to the model",
        description = "Messages appear in chronological order: oldest first, newest last. When the history of messages causes the input to exceed the maximum length, the oldest messages are removed until the entire prompt is within the allowed limit."
    )
    private List<Message> history;

    @Override
    public Output run(RunContext runContext) throws Exception {
        String projectId = runContext.render(this.getProjectId()).as(String.class).orElse(null);
        String region = runContext.render(this.getRegion()).as(String.class).orElseThrow();
        String modelId = runContext.render(this.getModelId()).as(String.class).orElseThrow();

        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn)) {
            var client = this.restClient(conn, region);

            // Mirrors the SDK chat session: each exchange is appended to the history sent with the next message.
            var conversation = new ArrayList<Map<String, Object>>();
            if (history != null) {
                for (var message : history) {
                    conversation.add(GenerateContentApi.textContent(runContext.render(message.content).as(String.class).orElseThrow()));
                }
            }

            var responses = new ArrayList<GenerateContentApi.Response>();
            if (context != null) {
                responses.add(this.sendMessage(client, projectId, region, modelId, conversation, runContext.render(context)));
            }
            for (var message : messages) {
                responses.add(this.sendMessage(client, projectId, region, modelId, conversation, runContext.render(message.content).as(String.class).orElseThrow()));
            }

            var candidates = responses.stream().flatMap(response -> response.candidatesOrEmpty().stream()).toList();
            sendMetrics(runContext, responses.stream().map(GenerateContentApi.Response::usageMetadata).toList());

            return Output.builder()
                .predictions(candidates.stream().map(Prediction::of).toList())
                .build();
        }
    }

    private GenerateContentApi.Response sendMessage(
        VertexAiRestClient client,
        String projectId,
        String region,
        String modelId,
        List<Map<String, Object>> conversation,
        String message) throws IOException {
        conversation.add(GenerateContentApi.textContent(message));
        var response = this.generateContent(client, projectId, region, modelId, List.copyOf(conversation));

        var candidate = response.candidatesOrEmpty().stream().findFirst();
        if (candidate.isPresent() && !candidate.get().parts().isEmpty() && !BLOCKING_FINISH_REASONS.contains(candidate.get().finishReasonOrDefault())) {
            conversation.add(GenerateContentApi.content(GenerateContentApi.ROLE_MODEL, List.of(GenerateContentApi.textPart(candidate.get().text()))));
        } else {
            // a reply that cannot be replayed must not leave two user turns back to back, so drop the question too.
            conversation.removeLast();
        }

        return response;
    }

    @Builder
    @Getter
    public static class Example {
        @PluginProperty(dynamic = true)
        @NotNull
        private String input;

        @PluginProperty(dynamic = true)
        @NotNull
        private String output;
    }

    @Builder
    @Getter
    @AllArgsConstructor
    public static class Message {
        @Schema(title = "This property is not used anymore since migration to Gemini LLM")
        @Deprecated
        @PluginProperty(dynamic = true)
        private String author;

        @NotNull
        private Property<String> content;
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "List of text predictions made by the model")
        private List<Prediction> predictions;
    }
}

package io.kestra.plugin.gcp.pubsub.model;

import java.io.FileOutputStream;
import java.io.OutputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.pubsub.v1.PubsubMessage;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Data;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.serializers.JacksonMapper;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

@KestraTest
class MessageRenderTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void messagesReadFromFileAreKeptAsText() throws Exception {
        var runContext = runContextFactory.of();
        var file = runContext.workingDir().createTempFile(".ion").toFile();
        try (OutputStream output = new FileOutputStream(file)) {
            FileSerde.write(output, message(EXPRESSION));
        }
        var uri = runContext.storage().putFile(file);

        var messages = publishable(runContext, uri.toString());

        assertThat(messages, hasSize(1));
        assertMessage(messages.getFirst(), EXPRESSION);
    }

    @Test
    void inlineMapIsRenderedOnce() throws Exception {
        var messages = publishable(contextWithValue(), message("{{ vars.value }}"));

        assertThat(messages, hasSize(1));
        assertMessage(messages.getFirst(), EXPRESSION);
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        var messages = publishable(contextWithValue(), List.of(message("{{ vars.value }}"), message("{{ 1 + 1 }}")));

        assertThat(messages, hasSize(2));
        assertMessage(messages.getFirst(), EXPRESSION);
        assertMessage(messages.getLast(), "2");
    }

    private RunContext contextWithValue() {
        return runContextFactory.of(Map.of("vars", Map.of("value", EXPRESSION)));
    }

    private static Map<String, Object> message(String value) {
        var message = new LinkedHashMap<String, Object>();
        message.put("data", value);
        message.put("attributes", Map.of("key", value));
        message.put("messageId", value);
        message.put("orderingKey", value);
        return message;
    }

    // same pipeline as the Publish task
    private static List<PubsubMessage> publishable(RunContext runContext, Object from) throws Exception {
        return Data.from(from)
            .readAs(runContext, Message.class, map -> JacksonMapper.toMap(map, Message.class))
            .collectList()
            .block()
            .stream()
            .map(message ->
            {
                try {
                    return message.to(SerdeType.STRING);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            })
            .toList();
    }

    private static void assertMessage(PubsubMessage message, String expected) {
        assertThat(message.getData().toStringUtf8(), is(expected));
        assertThat(message.getAttributesOrThrow("key"), is(expected));
        assertThat(message.getMessageId(), is(expected));
        assertThat(message.getOrderingKey(), is(expected));
    }
}

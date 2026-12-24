package io.kestra.plugin.gcp.pubsub.model;

import java.io.IOException;
import java.util.Map;

import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PubsubMessage;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.tasks.Output;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.jackson.Jacksonized;

@Getter
@Builder
@Jacksonized
public class Message implements Output {

    @Schema(
        title = "The message data, must be a string if serde type is 'STRING', otherwise a JSON object",
        description = "If it's a string, it can be a dynamic property otherwise not."
    )
    @PluginProperty(dynamic = true, group = "advanced")
    private Object data;

    @Schema(title = "The message attributes map")
    @PluginProperty(dynamic = true, group = "advanced")
    private Map<String, String> attributes;

    @Schema(title = "The message identifier")
    @PluginProperty(dynamic = true, group = "advanced")
    private String messageId;

    @Schema(title = "The message ordering key")
    @PluginProperty(dynamic = true, group = "connection")
    private String orderingKey;

    // Values are not rendered here: Data already renders inline messages, records read from a file are kept as is
    public PubsubMessage to(SerdeType serdeType) throws IOException {
        var builder = PubsubMessage.newBuilder();
        if (data != null) {
            byte[] serializedData;
            if (data instanceof String dataStr) {
                serializedData = dataStr.getBytes();
            } else if (data instanceof byte[] dataBytes && serdeType == SerdeType.STRING) {
                serializedData = dataBytes;
            } else {
                serializedData = serdeType.serialize(data);
            }
            builder.setData(ByteString.copyFrom(serializedData));
        }
        if (attributes != null && !attributes.isEmpty()) {
            builder.putAllAttributes(attributes);
        }
        if (messageId != null) {
            builder.setMessageId(messageId);
        }
        if (orderingKey != null) {
            builder.setOrderingKey(orderingKey);
        }
        return builder.build();
    }

    public static Message of(PubsubMessage message, SerdeType serdeType) throws IOException {
        var builder = Message.builder()
            .messageId(message.getMessageId())
            .attributes(message.getAttributesMap())
            .orderingKey(message.getOrderingKey());

        if (message.getData() != null) {
            var decodedData = message.getData().toByteArray();
            builder.data(serdeType.deserialize(decodedData));
        }

        return builder.build();
    }
}

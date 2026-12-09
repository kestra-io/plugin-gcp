package io.kestra.plugin.gcp;

import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

import io.kestra.core.models.property.Property;
import io.kestra.core.serializers.JacksonMapper;

public final class TestKeys {
    private TestKeys() {
    }

    /**
     * A generated service account key whose token endpoint is the given URI: nothing real is signed.
     */
    public static Property<String> serviceAccount(String tokenUri) throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var encodedKey = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII))
            .encodeToString(generator.generateKeyPair().getPrivate().getEncoded());

        Map<String, Object> key = new LinkedHashMap<>();
        key.put("type", "service_account");
        key.put("project_id", "my-project");
        key.put("private_key_id", "private-key-id");
        key.put("private_key", "-----BEGIN PRIVATE KEY-----\n" + encodedKey + "\n-----END PRIVATE KEY-----\n");
        key.put("client_email", "test@my-project.iam.gserviceaccount.com");
        key.put("client_id", "client-id");
        key.put("token_uri", tokenUri);
        return Property.ofValue(JacksonMapper.ofJson().writeValueAsString(key));
    }
}

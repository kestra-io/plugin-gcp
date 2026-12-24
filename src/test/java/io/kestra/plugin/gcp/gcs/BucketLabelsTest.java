package io.kestra.plugin.gcp.gcs;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
class BucketLabelsTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";
    private static final String INLINE_LABELS = "{\"team\":\"{{ vars.value }}\"}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void inlineLabelsAreRenderedOnce() throws Exception {
        var task = CreateBucket.builder()
            .name(Property.ofValue("bucket"))
            .labels(Property.ofExpression(INLINE_LABELS))
            .build();

        assertThat(task.bucketInfo(context()).getLabels(), is(Map.of("team", EXPRESSION)));
    }

    @Test
    void labelsFromVariableAreRenderedOnce() throws Exception {
        var task = CreateBucket.builder()
            .name(Property.ofValue("bucket"))
            .labels(Property.ofExpression("{{ vars.labels }}"))
            .build();

        assertThat(task.bucketInfo(context()).getLabels(), is(Map.of("team", EXPRESSION)));
    }

    private RunContext context() {
        return runContextFactory.of(Map.of("vars", Map.of("value", EXPRESSION, "labels", Map.of("team", EXPRESSION))));
    }
}

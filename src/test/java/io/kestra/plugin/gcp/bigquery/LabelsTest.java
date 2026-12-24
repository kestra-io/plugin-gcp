package io.kestra.plugin.gcp.bigquery;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
class LabelsTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";
    private static final String INLINE_LABELS = "{\"team\":\"{{ vars.value }}\"}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void datasetInlineLabelsAreRenderedOnce() throws Exception {
        var task = CreateDataset.builder()
            .name(Property.ofValue("dataset"))
            .labels(Property.ofExpression(INLINE_LABELS))
            .build();

        assertThat(task.datasetInfo(context()).getLabels(), is(Map.of("team", EXPRESSION)));
    }

    @Test
    void datasetLabelsFromVariableAreRenderedOnce() throws Exception {
        var task = CreateDataset.builder()
            .name(Property.ofValue("dataset"))
            .labels(Property.ofExpression("{{ vars.labels }}"))
            .build();

        assertThat(task.datasetInfo(context()).getLabels(), is(Map.of("team", EXPRESSION)));
    }

    @Test
    void tableInlineLabelsAreRenderedOnce() throws Exception {
        var task = CreateTable.builder()
            .labels(Property.ofExpression(INLINE_LABELS))
            .build();
        var builder = TableInfo.newBuilder(TableId.of("dataset", "table"), StandardTableDefinition.newBuilder().build());

        assertThat(task.build(builder, context()).build().getLabels(), is(Map.of("team", EXPRESSION)));
    }

    @Test
    void tableLabelsFromVariableAreRenderedOnce() throws Exception {
        var task = CreateTable.builder()
            .labels(Property.ofExpression("{{ vars.labels }}"))
            .build();
        var builder = TableInfo.newBuilder(TableId.of("dataset", "table"), StandardTableDefinition.newBuilder().build());

        assertThat(task.build(builder, context()).build().getLabels(), is(Map.of("team", EXPRESSION)));
    }

    private RunContext context() {
        return runContextFactory.of(Map.of("vars", Map.of("value", EXPRESSION, "labels", Map.of("team", EXPRESSION))));
    }
}

package io.kestra.plugin.gcp.resource;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.docs.JsonSchemaGenerator;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.flows.Flow;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.models.validations.ModelValidator;
import io.kestra.core.serializers.YamlParser;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

@KestraTest
class FetchValidationTest {
    @Inject
    private ModelValidator modelValidator;

    @Inject
    private JsonSchemaGenerator jsonSchemaGenerator;

    @Test
    void flowUsingTheTaskParsesAndValidates() {
        var flow = YamlParser.parse("""
            id: gcp_fetch_resources
            namespace: company.team

            variables:
              scope: projects/my-project

            tasks:
              - id: fetch
                type: io.kestra.plugin.gcp.resource.Fetch
                serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT') }}"
                scope: "{{ vars.scope }}"
                includeTypes:
                  - storage.googleapis.com/Bucket
                  - compute.googleapis.com/*
                excludeTypes:
                  - compute.googleapis.com/Route
                includeDefaults: true
                labels:
                  team: data
                excludeLabels:
                  env: prod
                maxResults: "{{ 100 }}"
            """, Flow.class);

        assertThat(modelValidator.isValid(flow).isPresent(), is(false));
        assertThat(flow.getTasks().getFirst(), instanceOf(Fetch.class));
    }

    @Test
    void flowWithoutScopeIsRejected() {
        var flow = YamlParser.parse("""
            id: gcp_fetch_resources
            namespace: company.team

            tasks:
              - id: fetch
                type: io.kestra.plugin.gcp.resource.Fetch
            """, Flow.class);

        var violations = modelValidator.isValid(flow);

        assertThat(violations.isPresent(), is(true));
        assertThat(violations.get().getMessage(), containsString("scope"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void filterPropertiesAreDocumented() {
        var schema = jsonSchemaGenerator.properties(Task.class, Fetch.class);
        var properties = (Map<String, Map<String, Object>>) schema.get("properties");

        assertThat(properties.get("includeTypes").get("title"), is("Resource types to fetch"));
        assertThat(properties.get("maxResults"), notNullValue());
    }
}

package io.kestra.plugin.gcp.firestore;

import java.io.*;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.commons.lang3.tuple.Pair;

import com.google.cloud.firestore.CollectionReference;
import com.google.cloud.firestore.Query.Direction;
import com.google.cloud.firestore.QueryDocumentSnapshot;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.FetchOutput;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;
import io.kestra.plugin.gcp.GcpClientProxy;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

import static io.kestra.core.utils.Rethrow.throwConsumer;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Query documents from Firestore",
    description = """
        Executes a Firestore query with optional filters, ordering, pagination, and fetch mode. Supports fetching first/all rows or storing results to a file.
        Each row carries the document ID in an `_id` field, unless the document already has its own `_id` field. A filter on `_id` matches that stored field, not the document ID.
        """
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: gcp_firestore_query
                namespace: company.team

                tasks:
                  - id: query
                    type: io.kestra.plugin.gcp.firestore.Query
                    collection: "persons"
                    filters:
                      - field: "lastname"
                        value: "Doe"
                """
        )
    },
    metrics = {
        @Metric(
            name = "records",
            type = Counter.TYPE,
            unit = "records",
            description = "Number of records queried from the Firestore collection."
        )
    }
)
public class Query extends AbstractFirestore implements RunnableTask<FetchOutput> {
    @Schema(
        title = "Fetch type",
        description = "FETCH_ONE returns first row; FETCH returns all rows in output; STORE writes rows to a file; NONE returns nothing."
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<FetchType> fetchType = Property.ofValue(FetchType.STORE);

    @Schema(
        title = "Filters",
        description = "List of field/operator/value filters applied as where clauses"
    )
    @PluginProperty(group = "processing")
    private List<Filter> filters;

    @Schema(
        title = "Order by field",
        description = """
            The field to sort results by. Documents lacking this field are omitted by Firestore.
            """
    )
    @PluginProperty(group = "processing")
    private Property<String> orderBy;

    @Schema(
        title = "Order direction",
        description = """
            Direction of ordering. Defaults to ASCENDING.
            """
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Direction> orderDirection = Property.ofValue(Direction.ASCENDING);

    @Schema(
        title = "Offset",
        description = """
            The number of results to skip. Must be greater than or equal to 0. Defaults to no offset if not set.
            """
    )
    @PluginProperty(group = "processing")
    private Property<@Min(0) Integer> offset;

    @Schema(
        title = "Limit",
        description = """
            The maximum number of results to return. Must be greater than or equal to 1. Defaults to no limit if not set.
            """
    )
    @PluginProperty(group = "processing")
    private Property<@Min(1) Integer> limit;

    @Override
    public FetchOutput run(RunContext runContext) throws Exception {
        var conn = this.gcpConnection(runContext);
        try (var scope = GcpClientProxy.scope(conn); var firestore = this.connection(runContext, conn)) {
            var collectionRef = this.collection(runContext, firestore);

            var query = getQuery(runContext, collectionRef, this.filters);

            if (this.orderBy != null) {
                query = query.orderBy(
                    runContext.render(this.orderBy).as(String.class)
                        .orElseThrow(() -> new IllegalArgumentException("Property 'orderBy' rendered to an empty value; check the expression or remove the property")),
                    runContext.render(this.orderDirection).as(Direction.class).orElse(Direction.ASCENDING)
                );
            }

            if (this.offset != null) {
                query = query.offset(
                    runContext.render(this.offset).as(Integer.class)
                        .orElseThrow(() -> new IllegalArgumentException("Property 'offset' rendered to an empty value; check the expression or remove the property"))
                );
            }

            if (this.limit != null) {
                query = query.limit(
                    runContext.render(this.limit).as(Integer.class)
                        .orElseThrow(() -> new IllegalArgumentException("Property 'limit' rendered to an empty value; check the expression or remove the property"))
                );
            }

            var queryDocumentSnapshots = query.get().get().getDocuments();

            var outputBuilder = FetchOutput.builder();
            switch (runContext.render(fetchType).as(FetchType.class).orElse(FetchType.STORE)) {
                case FETCH:
                    Pair<List<Object>, Long> fetch = this.fetch(queryDocumentSnapshots);
                    outputBuilder
                        .rows(fetch.getLeft())
                        .size(fetch.getRight());
                    break;

                case FETCH_ONE:
                    var o = this.fetchOne(queryDocumentSnapshots);

                    outputBuilder
                        .row(o)
                        .size(o != null ? 1L : 0L);
                    break;

                case STORE:
                    Pair<URI, Long> store = this.store(runContext, queryDocumentSnapshots);
                    outputBuilder
                        .uri(store.getLeft())
                        .size(store.getRight());
                    break;
            }

            var output = outputBuilder.build();

            runContext.metric(
                Counter.of(
                    "records", output.getSize(),
                    "collection", collectionRef.getId()
                )
            );

            return output;
        }
    }

    private com.google.cloud.firestore.Query getQuery(RunContext runContext, CollectionReference collectionRef, List<Filter> filters)
        throws IllegalVariableEvaluationException {
        // this is a no-op but allow to create an empty query
        var query = collectionRef.offset(0);
        if (this.filters == null || this.filters.isEmpty()) {
            return query;
        }

        for (Filter option : filters) {
            query = appendQueryPart(runContext, query, option);
        }
        return query;
    }

    private com.google.cloud.firestore.Query appendQueryPart(RunContext runContext, com.google.cloud.firestore.Query query,
        Filter filter)
        throws IllegalVariableEvaluationException {
        switch (runContext.render(filter.getOperator()).as(QueryOperator.class).orElseThrow()) {
            case EQUAL_TO: {
                return query.whereEqualTo(
                    runContext.render(filter.getField()).as(String.class).orElseThrow(),
                    runContext.render(filter.getValue()).as(String.class).orElse(null)
                );
            }
            case NOT_EQUAL_TO: {
                return query.whereNotEqualTo(
                    runContext.render(filter.getField()).as(String.class).orElseThrow(),
                    runContext.render(filter.getValue()).as(String.class).orElse(null)
                );
            }
            case LESS_THAN: {
                return query.whereLessThan(
                    runContext.render(filter.getField()).as(String.class).orElseThrow(),
                    runContext.render(filter.getValue()).as(String.class).orElseThrow()
                );
            }
            case LESS_THAN_OR_EQUAL_TO: {
                return query.whereLessThanOrEqualTo(
                    runContext.render(filter.getField()).as(String.class).orElseThrow(),
                    runContext.render(filter.getValue()).as(String.class).orElseThrow()
                );
            }
            case GREATER_THAN: {
                return query.whereGreaterThan(
                    runContext.render(filter.getField()).as(String.class).orElseThrow(),
                    runContext.render(filter.getValue()).as(String.class).orElseThrow()
                );
            }
            case GREATER_THAN_OR_EQUAL_TO: {
                return query.whereGreaterThanOrEqualTo(
                    runContext.render(filter.getField()).as(String.class).orElseThrow(),
                    runContext.render(filter.getValue()).as(String.class).orElseThrow()
                );
            }
            // more where clause could be supported, but we need to validate that the value is a List
        }
        // Should never occur
        throw new IllegalArgumentException("Unknown QueryOperator: " + filter.getOperator());
    }

    private Pair<URI, Long> store(RunContext runContext, List<QueryDocumentSnapshot> documents) throws IOException {
        File tempFile = runContext.workingDir().createTempFile(".ion").toFile();

        try (var output = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
            var flux = Flux.fromIterable(documents).map(Query::toRow);
            Long count = FileSerde.writeAll(output, flux).block();

            return Pair.of(
                runContext.storage().putFile(tempFile),
                count
            );
        }
    }

    private Pair<List<Object>, Long> fetch(List<QueryDocumentSnapshot> documents) {
        List<Object> result = new ArrayList<>();
        AtomicLong count = new AtomicLong();

        documents.forEach(throwConsumer(snapshot ->
        {
            count.incrementAndGet();
            result.add(toRow(snapshot));
        }));

        return Pair.of(result, count.get());
    }

    private Map<String, Object> fetchOne(List<QueryDocumentSnapshot> documents) {
        if (documents.isEmpty()) {
            return null;
        }

        return toRow(documents.getFirst());
    }

    private static Map<String, Object> toRow(QueryDocumentSnapshot snapshot) {
        var row = new LinkedHashMap<String, Object>(snapshot.getData().size() + 1);
        row.put("_id", snapshot.getId());
        row.putAll(snapshot.getData());
        return row;
    }

    @SuperBuilder
    @NoArgsConstructor
    @Getter
    @Schema(
        title = "A filter for the where clause"
    )
    public static class Filter {
        @Schema(
            title = "Field name for the filter"
        )
        @NotNull
        private Property<String> field;

        @Schema(
            title = "Field value for the filter",
            description = "Field value for the filter. Only strings are supported at the moment."
        )
        @NotNull
        private Property<String> value;

        @Schema(
            title = "The operator for the filter, by default EQUAL_TO that will call 'collection.whereEqualTo(name, value)'"
        )
        @Builder.Default
        private Property<QueryOperator> operator = Property.ofValue(QueryOperator.EQUAL_TO);
    }

    public enum QueryOperator {
        EQUAL_TO,
        NOT_EQUAL_TO,
        LESS_THAN,
        LESS_THAN_OR_EQUAL_TO,
        GREATER_THAN,
        GREATER_THAN_OR_EQUAL_TO
    }
}

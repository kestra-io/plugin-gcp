package io.kestra.plugin.gcp.resource;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import org.slf4j.Logger;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.cloud.asset.v1.AssetServiceClient;
import com.google.cloud.asset.v1.AssetServiceSettings;
import com.google.cloud.asset.v1.RelatedResource;
import com.google.cloud.asset.v1.ResourceSearchResult;
import com.google.cloud.asset.v1.SearchAllResourcesRequest;
import com.google.cloud.asset.v1.SearchAllResourcesResponse;
import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.FieldMask;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import com.google.protobuf.Value;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.cloudproviders.shared.CloudProvider;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.CloudResourceService;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;
import io.kestra.plugin.cloudproviders.shared.ResourceFilter;
import io.kestra.plugin.cloudproviders.shared.ResourceFilterInterface;
import io.kestra.plugin.gcp.GcpClientProxy;
import io.kestra.plugin.gcp.shared.AbstractTask;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Fetch Google Cloud resources with Cloud Asset Inventory",
    description = """
        Lists the resources of a project, folder or organization with the Cloud Asset Inventory `searchAllResources` API and writes one Ion record per resource to internal storage.

        The caller needs `cloudasset.assets.searchAllResources` on the scope and the Cloud Asset API enabled on the quota project. When `projectId` is set, it is the quota project and the caller also needs `serviceusage.services.use` on it.

        `account` is the project ID, or the project number when the project cannot be read. `region` is null for global resources, a zone is written as its region with the zone kept in `properties.zone`, and multi-regions such as `US` are kept as is. \
        Exact `includeTypes` are sent to the API, globs are applied by the task. Default resources are the `default` network, its subnetworks, `default-allow-*` firewall rules and `default-route-*` routes, and the Compute Engine and App Engine default service accounts."""
)
@Plugin(
    metrics = {
        @Metric(name = "records", type = Counter.TYPE, unit = "records", description = "Number of resources written, including excluded ID-only rows.")
    },
    examples = {
        @Example(
            title = "Fetch every resource of a project",
            full = true,
            code = """
                id: gcp_fetch_resources
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.gcp.resource.Fetch
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT') }}"
                    scope: projects/my-project
                """
        ),
        @Example(
            title = "Fetch the storage buckets and VM instances of an organization, writing resources labeled env=prod as ID-only rows",
            full = true,
            code = """
                id: gcp_fetch_org_resources
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.gcp.resource.Fetch
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT') }}"
                    scope: organizations/123456789012
                    includeTypes:
                      - storage.googleapis.com/Bucket
                      - compute.googleapis.com/Instance
                    excludeLabels:
                      env: prod
                    maxResults: 10000
                """
        )
    }
)
public class Fetch extends AbstractTask implements RunnableTask<ResourceFetchOutput>, ResourceFilterInterface {
    private static final Pattern SCOPE = Pattern.compile("^(projects|folders|organizations)/[^/\\s]+$");
    private static final Pattern COMPUTE_SERVICE_ACCOUNT = Pattern.compile("^\\d+-compute@developer\\.gserviceaccount\\.com$");
    private static final Pattern APP_ENGINE_SERVICE_ACCOUNT = Pattern.compile("^[a-z][a-z0-9-]*@appspot\\.gserviceaccount\\.com$");
    private static final Set<String> DEFAULT_FIREWALLS = Set.of(
        "default-allow-icmp", "default-allow-internal", "default-allow-rdp", "default-allow-ssh"
    );
    // gRPC field masks take proto field names, so snake_case: camelCase paths are rejected as INVALID_ARGUMENT.
    static final List<String> READ_MASK = List.of(
        "name", "asset_type", "project", "folders", "organization", "display_name", "description", "location", "labels",
        "network_tags", "kms_keys", "create_time", "update_time", "state", "additional_attributes", "parent_full_resource_name",
        "parent_asset_type", "relationships", "versioned_resources"
    );
    static final String PROJECT_TYPE = "cloudresourcemanager.googleapis.com/Project";
    static final List<String> PROJECT_READ_MASK = List.of("name", "project", "additional_attributes");
    static final int PAGE_SIZE = 500;
    static final int PROJECT_LOOKUP_BATCH = 10;
    private static final Pattern ZONE = Pattern.compile("^([a-z]+-[a-z]+\\d+)-[a-z]$");

    @Schema(
        title = "Scope to search",
        description = """
            A project, folder or organization: `projects/my-project`, `folders/123` or `organizations/456`.
            Not to be confused with `scopes`, the OAuth scopes of the credentials."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> scope;

    private Property<List<String>> includeTypes;

    private Property<List<String>> excludeTypes;

    private Property<Boolean> includeDefaults;

    private Property<Map<String, String>> labels;

    private Property<Map<String, String>> excludeLabels;

    private Property<Integer> maxResults;

    @Override
    public ResourceFetchOutput run(RunContext runContext) throws Exception {
        var rScope = runContext.render(this.scope).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("'scope' is required. Set it to 'projects/<id>', 'folders/<id>' or 'organizations/<id>'."));
        if (!SCOPE.matcher(rScope).matches()) {
            throw new IllegalArgumentException(
                "Invalid scope '%s'. Use 'projects/<id>', 'folders/<id>' or 'organizations/<id>'.".formatted(rScope)
            );
        }

        var filter = ResourceFilter.of(runContext, this);
        var request = SearchAllResourcesRequest.newBuilder()
            .setScope(rScope)
            .setPageSize(PAGE_SIZE)
            .setReadMask(FieldMask.newBuilder().addAllPaths(READ_MASK).build());
        serverSideTypes(filter).forEach(request::addAssetTypes);

        var conn = this.gcpConnection(runContext);
        try (var proxyScope = GcpClientProxy.scope(conn); var client = this.assetServiceClient(runContext, conn)) {
            return CloudResourceService.write(
                runContext,
                filter,
                Fetch::isDefault,
                List.of(new CloudResourceService.Scope(rScope, search(client, request.build(), rScope, runContext.logger())))
            );
        }
    }

    @VisibleForTesting
    AssetServiceClient assetServiceClient(RunContext runContext, GcpConnection conn) throws IllegalVariableEvaluationException, IOException {
        var settings = GcpClientProxy.applyGrpc(AssetServiceSettings.newBuilder(), conn);
        if (conn.credentials() != null) {
            settings.setCredentialsProvider(FixedCredentialsProvider.create(conn.credentials()));
        }
        runContext.render(this.projectId).as(String.class).ifPresent(settings::setQuotaProjectId);
        // The client retries only UNAVAILABLE, within 5 minutes. Quota errors on large scopes are retried too, starting slower.
        var searchSettings = settings.searchAllResourcesSettings();
        searchSettings
            .setRetryableCodes(StatusCode.Code.UNAVAILABLE, StatusCode.Code.RESOURCE_EXHAUSTED)
            .setRetrySettings(searchSettings.getRetrySettings().toBuilder().setInitialRetryDelayDuration(Duration.ofSeconds(1)).build());
        return AssetServiceClient.create(settings.build());
    }

    private static Flux<CloudResource> search(AssetServiceClient client, SearchAllResourcesRequest request, String rScope, Logger logger) {
        var callable = client.searchAllResourcesCallable();
        return Flux.defer(() ->
        {
            var projectIds = new ProjectIds(callable, rScope, logger);
            return pages(callable, request).concatMapIterable(
                response ->
                {
                    projectIds.resolve(response.getResultsList());
                    return response.getResultsList().stream().map(result -> toCloudResource(result, projectIds.known)).toList();
                },
                1
            );
        })
            .onErrorMap(ApiException.class, error -> translate(error, rScope));
    }

    // One page is requested at a time so pages stop being fetched once maxResults is reached.
    private static Flux<SearchAllResourcesResponse> pages(
        UnaryCallable<SearchAllResourcesRequest, SearchAllResourcesResponse> callable,
        SearchAllResourcesRequest request) {
        return Flux.<SearchAllResourcesResponse, Optional<String>> generate(
            () -> Optional.of(""),
            (pageToken, sink) ->
            {
                if (pageToken.isEmpty()) {
                    sink.complete();
                    return pageToken;
                }
                var response = callable.call(request.toBuilder().setPageToken(pageToken.get()).build());
                sink.next(response);
                return response.getNextPageToken().isEmpty() ? Optional.empty() : Optional.of(response.getNextPageToken());
            }
        );
    }

    // Resources carry only their project number: the project IDs are read from the project rows of the numbers seen, page by page.
    private static final class ProjectIds {
        private final UnaryCallable<SearchAllResourcesRequest, SearchAllResourcesResponse> callable;
        private final String rScope;
        private final Logger logger;
        private final Map<String, String> known = new HashMap<>();
        private boolean isLookupFailed;

        private ProjectIds(UnaryCallable<SearchAllResourcesRequest, SearchAllResourcesResponse> callable, String rScope, Logger logger) {
            this.callable = callable;
            this.rScope = rScope;
            this.logger = logger;
        }

        private void resolve(List<ResourceSearchResult> results) {
            var unknown = results.stream()
                .map(ResourceSearchResult::getProject)
                .filter(project -> !project.isEmpty())
                .map(Fetch::lastSegment)
                .filter(number -> !known.containsKey(number))
                .distinct()
                .toList();
            for (var from = 0; from < unknown.size() && !isLookupFailed; from += PROJECT_LOOKUP_BATCH) {
                lookup(unknown.subList(from, Math.min(from + PROJECT_LOOKUP_BATCH, unknown.size())));
            }
            // A number left unresolved is written as is and never looked up again.
            unknown.forEach(number -> known.putIfAbsent(number, number));
        }

        private void lookup(List<String> numbers) {
            var request = SearchAllResourcesRequest.newBuilder()
                .setScope(rScope)
                .setQuery("project:(%s)".formatted(String.join(" OR ", numbers)))
                .addAssetTypes(PROJECT_TYPE)
                .setPageSize(PAGE_SIZE)
                .setReadMask(FieldMask.newBuilder().addAllPaths(PROJECT_READ_MASK).build())
                .build();
            try {
                callable.call(request).getResultsList().forEach(project ->
                {
                    var projectId = project.getAdditionalAttributes().getFieldsMap().get("projectId");
                    if (projectId != null && projectId.hasStringValue() && !projectId.getStringValue().isEmpty()) {
                        known.put(lastSegment(project.getProject().isEmpty() ? project.getName() : project.getProject()), projectId.getStringValue());
                    }
                });
            } catch (ApiException e) {
                isLookupFailed = true;
                logger.warn("Could not read the project IDs of '{}', so the project number is written as account. Details: {}", rScope, e.getMessage());
            }
        }
    }

    private static List<String> serverSideTypes(ResourceFilter filter) {
        var types = filter.includeTypes();
        var isExact = types.stream().noneMatch(type -> type.contains("*") || type.contains("?"));
        return isExact ? types : List.of();
    }

    private static IllegalStateException translate(ApiException error, String rScope) {
        var message = switch (error.getStatusCode().getCode()) {
            case PERMISSION_DENIED ->
                "Permission denied searching resources of '%s'. Grant the caller the 'cloudasset.assets.searchAllResources' permission on this scope, enable the Cloud Asset API on the project used for quota, and when projectId is set grant 'serviceusage.services.use' on it. Details: %s";
            case NOT_FOUND -> "Scope '%s' was not found. Check that the project, folder or organization exists. Details: %s";
            case UNAUTHENTICATED -> "Google Cloud rejected the credentials while searching '%s'. Check the 'serviceAccount' or the environment credentials. Details: %s";
            case INVALID_ARGUMENT -> "The Cloud Asset API rejected the search of '%s'. Check the scope and that every exact 'includeTypes' entry is a supported asset type. Details: %s";
            default -> "The Cloud Asset API failed while searching '%s'. Retry later or check the Google Cloud status. Details: %s";
        };
        return new IllegalStateException(message.formatted(rScope, error.getMessage()), error);
    }

    static CloudResource toCloudResource(ResourceSearchResult result, Map<String, String> projectIds) {
        var relationships = new LinkedHashMap<String, Object>();
        result.getRelationshipsMap().forEach(
            (type, related) -> relationships.put(
                type,
                related.getRelatedResourcesList().stream().map(RelatedResource::getFullResourceName).toList()
            )
        );

        var versioned = new ArrayList<Map<String, Object>>();
        result.getVersionedResourcesList().forEach(resource ->
        {
            var entry = new LinkedHashMap<String, Object>();
            entry.put("version", resource.getVersion());
            entry.put("resource", toMap(resource.getResource()));
            versioned.add(entry);
        });

        var properties = new LinkedHashMap<String, Object>();
        properties.put("zone", ZONE.matcher(result.getLocation()).matches() ? result.getLocation() : null);
        properties.put("parentFullResourceName", result.getParentFullResourceName());
        properties.put("parentAssetType", result.getParentAssetType());
        properties.put("project", result.getProject());
        properties.put("folders", List.copyOf(result.getFoldersList()));
        properties.put("organization", result.getOrganization());
        properties.put("state", result.getState());
        properties.put("description", result.getDescription());
        properties.put("kmsKeys", List.copyOf(result.getKmsKeysList()));
        properties.put("networkTags", List.copyOf(result.getNetworkTagsList()));
        properties.put("updateTime", result.hasUpdateTime() ? toInstant(result.getUpdateTime()).toString() : null);
        properties.put("additionalAttributes", result.hasAdditionalAttributes() ? toMap(result.getAdditionalAttributes()) : null);
        properties.put("relationships", relationships);
        properties.put("versionedResources", versioned);
        // Protobuf returns "" and empty lists for unset fields, which would only add noise to every record.
        properties.values().removeIf(
            value -> value == null
                || value instanceof String text && text.isEmpty()
                || value instanceof Collection<?> collection && collection.isEmpty()
                || value instanceof Map<?, ?> map && map.isEmpty()
        );

        var id = result.getName();
        var projectNumber = result.getProject().isEmpty() ? null : lastSegment(result.getProject());
        return CloudResource.builder()
            .provider(CloudProvider.GCP)
            .id(id)
            .type(result.getAssetType())
            .name(result.getDisplayName().isEmpty() ? lastSegment(id) : result.getDisplayName())
            .account(projectNumber == null ? null : projectIds.getOrDefault(projectNumber, projectNumber))
            .region(region(result.getLocation()))
            .labels(Map.copyOf(result.getLabelsMap()))
            .createdAt(result.hasCreateTime() ? toInstant(result.getCreateTime()) : null)
            .properties(properties)
            .build();
    }

    static boolean isDefault(CloudResource resource) {
        var id = resource.getId();
        var name = lastSegment(id);
        return switch (resource.getType()) {
            case "compute.googleapis.com/Network", "compute.googleapis.com/Subnetwork" -> name.equals("default");
            case "compute.googleapis.com/Firewall" -> DEFAULT_FIREWALLS.contains(name);
            case "compute.googleapis.com/Route" -> name.startsWith("default-route-");
            case "iam.googleapis.com/ServiceAccount" -> {
                var email = resource.getProperties().get("additionalAttributes") instanceof Map<?, ?> attributes
                    && attributes.get("email") instanceof String value ? value : name;
                yield COMPUTE_SERVICE_ACCOUNT.matcher(email).matches() || APP_ENGINE_SERVICE_ACCOUNT.matcher(email).matches();
            }
            default -> false;
        };
    }

    // Zonal resources carry their zone, such as us-central1-a, so they group with the regional resources of us-central1.
    private static String region(String location) {
        if (location.equals("global")) {
            return null;
        }
        var zone = ZONE.matcher(location);
        return zone.matches() ? zone.group(1) : location;
    }

    private static String lastSegment(String path) {
        return path.substring(path.lastIndexOf('/') + 1);
    }

    private static Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    private static Map<String, Object> toMap(Struct struct) {
        var map = new LinkedHashMap<String, Object>();
        struct.getFieldsMap().forEach((key, value) -> map.put(key, toJava(value)));
        return map;
    }

    private static Object toJava(Value value) {
        return switch (value.getKindCase()) {
            case STRING_VALUE -> value.getStringValue();
            case BOOL_VALUE -> value.getBoolValue();
            case NUMBER_VALUE -> {
                var number = value.getNumberValue();
                yield number == Math.rint(number) && Math.abs(number) < 1e15 ? (Object) (long) number : (Object) number;
            }
            case STRUCT_VALUE -> toMap(value.getStructValue());
            case LIST_VALUE -> value.getListValue().getValuesList().stream().map(Fetch::toJava).toList();
            case NULL_VALUE, KIND_NOT_SET -> null;
        };
    }
}

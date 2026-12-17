package io.kestra.plugin.gcp.resource;

import java.net.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.google.api.core.ApiFuture;
import com.google.api.core.ApiFutures;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
import com.google.api.gax.rpc.ApiCallContext;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.api.gax.rpc.PermissionDeniedException;
import com.google.api.gax.rpc.ResourceExhaustedException;
import com.google.api.gax.rpc.UnaryCallable;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.asset.v1.AssetServiceClient;
import com.google.cloud.asset.v1.RelatedResource;
import com.google.cloud.asset.v1.RelatedResources;
import com.google.cloud.asset.v1.ResourceSearchResult;
import com.google.cloud.asset.v1.SearchAllResourcesRequest;
import com.google.cloud.asset.v1.SearchAllResourcesResponse;
import com.google.cloud.asset.v1.VersionedResource;
import com.google.protobuf.ListValue;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import com.google.protobuf.Value;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.cloudproviders.shared.CloudProvider;
import io.kestra.plugin.cloudproviders.shared.CloudResource;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput;
import io.kestra.plugin.cloudproviders.shared.ResourceFetchOutput.Status;
import io.kestra.plugin.gcp.shared.CredentialService.GcpConnection;
import io.kestra.plugin.gcp.shared.GcpProxy;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class FetchTest {
    private static final String SCOPE = "projects/my-project";

    @Inject
    private RunContextFactory runContextFactory;

    // Answers the project ID lookup with projectHandler, empty by default, and records it apart from the resource search requests.
    private static final class FakeCallable extends UnaryCallable<SearchAllResourcesRequest, SearchAllResourcesResponse> {
        private final List<SearchAllResourcesRequest> requests = new CopyOnWriteArrayList<>();
        private final List<SearchAllResourcesRequest> projectRequests = new CopyOnWriteArrayList<>();
        private final Function<SearchAllResourcesRequest, SearchAllResourcesResponse> handler;
        private Function<SearchAllResourcesRequest, SearchAllResourcesResponse> projectHandler = request -> page("");

        private FakeCallable(Function<SearchAllResourcesRequest, SearchAllResourcesResponse> handler) {
            this.handler = handler;
        }

        private FakeCallable projects(Function<SearchAllResourcesRequest, SearchAllResourcesResponse> projectHandler) {
            this.projectHandler = projectHandler;
            return this;
        }

        @Override
        public ApiFuture<SearchAllResourcesResponse> futureCall(SearchAllResourcesRequest request, ApiCallContext context) {
            var isProjectLookup = request.getReadMask().getPathsList().equals(Fetch.PROJECT_READ_MASK);
            (isProjectLookup ? projectRequests : requests).add(request);
            try {
                return ApiFutures.immediateFuture((isProjectLookup ? projectHandler : handler).apply(request));
            } catch (ApiException e) {
                return ApiFutures.immediateFailedFuture(e);
            }
        }
    }

    private static ResourceSearchResult result(String name, String type) {
        return ResourceSearchResult.newBuilder().setName(name).setAssetType(type).setProject("projects/123456789012").build();
    }

    private static SearchAllResourcesResponse page(String nextToken, ResourceSearchResult... results) {
        return SearchAllResourcesResponse.newBuilder().addAllResults(List.of(results)).setNextPageToken(nextToken).build();
    }

    private static FakeCallable pages(SearchAllResourcesResponse... pages) {
        return new FakeCallable(request ->
        {
            var index = request.getPageToken().isEmpty() ? 0 : Integer.parseInt(request.getPageToken());
            return pages[index];
        });
    }

    private static AssetServiceClient client(FakeCallable callable) {
        var client = Mockito.mock(AssetServiceClient.class);
        Mockito.when(client.searchAllResourcesCallable()).thenReturn(callable);
        return client;
    }

    private static final class TaskUnderTest {
        private final Fetch.FetchBuilder<?, ?> builder;
        private final AssetServiceClient client;

        private TaskUnderTest(AssetServiceClient client) {
            this.client = client;
            this.builder = Fetch.builder()
                .id("fetch_%s".formatted(IdUtils.create()))
                .type(Fetch.class.getName())
                .scope(Property.ofValue(SCOPE));
        }

        private TaskUnderTest scope(Property<String> scope) {
            builder.scope(scope);
            return this;
        }

        private TaskUnderTest maxResults(Property<Integer> maxResults) {
            builder.maxResults(maxResults);
            return this;
        }

        private TaskUnderTest includeDefaults(Property<Boolean> includeDefaults) {
            builder.includeDefaults(includeDefaults);
            return this;
        }

        private TaskUnderTest includeTypes(Property<List<String>> includeTypes) {
            builder.includeTypes(includeTypes);
            return this;
        }

        private ResourceFetchOutput run(RunContext runContext) throws Exception {
            var task = Mockito.spy(builder.build());
            Mockito.doReturn(new GcpConnection(null, null)).when(task).gcpConnection(runContext);
            Mockito.doReturn(client).when(task).assetServiceClient(Mockito.eq(runContext), Mockito.any());
            return task.run(runContext);
        }
    }

    private static TaskUnderTest task(AssetServiceClient client) {
        return new TaskUnderTest(client);
    }

    private static List<CloudResource> read(RunContext runContext, ResourceFetchOutput output) throws Exception {
        try (var input = runContext.storage().getFile(output.getUri())) {
            return FileSerde.readAll(input, CloudResource.class).collectList().block();
        }
    }

    @Test
    void mapsASearchResultToACloudResource() throws Exception {
        var attributes = Struct.newBuilder()
            .putFields("storageClass", Value.newBuilder().setStringValue("STANDARD").build())
            .putFields("versioning", Value.newBuilder().setBoolValue(true).build())
            .putFields("retentionDays", Value.newBuilder().setNumberValue(30).build())
            .putFields(
                "subnets", Value.newBuilder().setListValue(
                    ListValue.newBuilder()
                        .addValues(Value.newBuilder().setStringValue("//compute.googleapis.com/projects/my-project/regions/europe-west1/subnetworks/s1"))
                ).build()
            )
            .build();
        var bucket = result("//storage.googleapis.com/my-bucket", "storage.googleapis.com/Bucket").toBuilder()
            .setDisplayName("my-bucket")
            .setLocation("EUROPE-WEST1")
            .putLabels("env", "prod")
            .setCreateTime(Timestamp.newBuilder().setSeconds(1_767_323_045))
            .setState("ACTIVE")
            .setOrganization("organizations/456")
            .addFolders("folders/789")
            .setParentFullResourceName("//cloudresourcemanager.googleapis.com/projects/123456789012")
            .setAdditionalAttributes(attributes)
            .putRelationships(
                "INSTANCE_TO_DISK", RelatedResources.newBuilder()
                    .addRelatedResources(
                        RelatedResource.newBuilder().setAssetType("compute.googleapis.com/Disk").setFullResourceName("//compute.googleapis.com/projects/my-project/zones/z/disks/d1")
                    )
                    .build()
            )
            .addVersionedResources(
                VersionedResource.newBuilder().setVersion("v1").setResource(
                    Struct.newBuilder().putFields("network", Value.newBuilder().setStringValue("default").build())
                )
            )
            .build();
        var runContext = runContextFactory.of();

        var output = task(client(pages(page("", bucket)))).run(runContext);

        assertThat(output.getSize(), is(1L));
        assertThat(output.getComplete(), is(true));
        var resource = read(runContext, output).getFirst();
        assertThat(resource.getProvider(), is(CloudProvider.GCP));
        assertThat(resource.getId(), is("//storage.googleapis.com/my-bucket"));
        assertThat(resource.getType(), is("storage.googleapis.com/Bucket"));
        assertThat(resource.getName(), is("my-bucket"));
        assertThat(resource.getAccount(), is("123456789012"));
        assertThat(resource.getRegion(), is("EUROPE-WEST1"));
        assertThat(resource.getLabels(), is(Map.of("env", "prod")));
        assertThat(resource.getCreatedAt(), is(Instant.ofEpochSecond(1_767_323_045)));
        assertThat(resource.isExcluded(), is(false));
        var properties = resource.getProperties();
        assertThat(properties.get("project"), is("projects/123456789012"));
        assertThat(properties.get("organization"), is("organizations/456"));
        assertThat(properties.get("folders"), is(List.of("folders/789")));
        assertThat(properties.get("state"), is("ACTIVE"));
        assertThat(properties.get("parentFullResourceName"), is("//cloudresourcemanager.googleapis.com/projects/123456789012"));
        assertThat(
            properties.get("additionalAttributes"), is(
                Map.of(
                    "storageClass", "STANDARD",
                    "versioning", true,
                    "retentionDays", 30,
                    "subnets", List.of("//compute.googleapis.com/projects/my-project/regions/europe-west1/subnetworks/s1")
                )
            )
        );
        assertThat(properties.get("relationships"), is(Map.of("INSTANCE_TO_DISK", List.of("//compute.googleapis.com/projects/my-project/zones/z/disks/d1"))));
        assertThat(properties.get("versionedResources"), is(List.of(Map.of("version", "v1", "resource", Map.of("network", "default")))));
    }

    private static ResourceSearchResult project(String number, String projectId) {
        return ResourceSearchResult.newBuilder()
            .setName("//cloudresourcemanager.googleapis.com/projects/%s".formatted(number))
            .setAssetType(Fetch.PROJECT_TYPE)
            .setProject("projects/%s".formatted(number))
            .setAdditionalAttributes(Struct.newBuilder().putFields("projectId", Value.newBuilder().setStringValue(projectId).build()))
            .build();
    }

    @Test
    void projectIdsAreLookedUpOnlyForTheProjectsOfEachPage() throws Exception {
        var other = result("//storage.googleapis.com/other", "storage.googleapis.com/Bucket").toBuilder().setProject("projects/222").build();
        var unseen = result("//storage.googleapis.com/unseen", "storage.googleapis.com/Bucket").toBuilder().setProject("projects/333").build();
        var callable = pages(
            page("1", result("//storage.googleapis.com/mine", "storage.googleapis.com/Bucket"), other),
            page("", unseen, result("//storage.googleapis.com/mine-too", "storage.googleapis.com/Bucket"))
        ).projects(request -> request.getQuery().contains("222") ? page("", project("123456789012", "my-project"), project("222", "other-project")) : page(""));
        var runContext = runContextFactory.of();

        var output = task(client(callable)).run(runContext);

        assertThat(
            read(runContext, output).stream().map(CloudResource::getAccount).toList(),
            contains("my-project", "other-project", "333", "my-project")
        );
        assertThat(
            callable.projectRequests.stream().map(SearchAllResourcesRequest::getQuery).toList(),
            contains("project:(123456789012 OR 222)", "project:(333)")
        );
        var lookup = callable.projectRequests.getFirst();
        assertThat(lookup.getScope(), is(SCOPE));
        assertThat(lookup.getAssetTypesList(), contains(Fetch.PROJECT_TYPE));
    }

    @Test
    void projectLookupsAreBatched() throws Exception {
        var results = IntStream.rangeClosed(1, Fetch.PROJECT_LOOKUP_BATCH + 1)
            .mapToObj(number -> result("//a/%d".formatted(number), "t/A").toBuilder().setProject("projects/%d".formatted(number)).build())
            .toArray(ResourceSearchResult[]::new);
        var callable = pages(page("", results));

        task(client(callable)).run(runContextFactory.of());

        assertThat(
            callable.projectRequests.stream().map(SearchAllResourcesRequest::getQuery).toList(),
            contains("project:(1 OR 2 OR 3 OR 4 OR 5 OR 6 OR 7 OR 8 OR 9 OR 10)", "project:(11)")
        );
    }

    @Test
    void failedProjectLookupWritesTheProjectNumberAndStopsLookingUp() throws Exception {
        var other = result("//a/2", "t/A").toBuilder().setProject("projects/222").build();
        var callable = pages(page("1", result("//a/1", "t/A")), page("", other)).projects(request ->
        {
            throw new ResourceExhaustedException(new RuntimeException("quota exceeded"), GrpcStatusCode.of(io.grpc.Status.Code.RESOURCE_EXHAUSTED), false);
        });
        var runContext = runContextFactory.of();

        var output = task(client(callable)).run(runContext);

        assertThat(read(runContext, output).stream().map(CloudResource::getAccount).toList(), contains("123456789012", "222"));
        assertThat(output.getComplete(), is(true));
        assertThat(callable.projectRequests, hasSize(1));
    }

    @Test
    void locationIsWrittenAsARegion() {
        var global = Fetch.toCloudResource(
            result("//compute.googleapis.com/projects/p/global/networks/n", "compute.googleapis.com/Network").toBuilder().setLocation("global").build(),
            Map.of()
        );
        var zonal = Fetch.toCloudResource(result("//a/1", "t/A").toBuilder().setLocation("us-central1-a").build(), Map.of());
        var multiRegion = Fetch.toCloudResource(result("//a/2", "t/A").toBuilder().setLocation("EU").build(), Map.of());

        assertThat(global.getRegion(), nullValue());
        assertThat(global.getName(), is("n"));
        assertThat(zonal.getRegion(), is("us-central1"));
        assertThat(zonal.getProperties().get("zone"), is("us-central1-a"));
        assertThat(multiRegion.getRegion(), is("EU"));
        assertThat(multiRegion.getProperties().containsKey("zone"), is(false));
    }

    @Test
    void readsEveryPage() throws Exception {
        var callable = pages(
            page("1", result("//a/1", "t/A"), result("//a/2", "t/A")),
            page("2", result("//a/3", "t/A"), result("//a/4", "t/A")),
            page("", result("//a/5", "t/A"))
        );
        var client = client(callable);
        var runContext = runContextFactory.of();

        var output = task(client).run(runContext);

        assertThat(read(runContext, output).stream().map(CloudResource::getId).toList(), contains("//a/1", "//a/2", "//a/3", "//a/4", "//a/5"));
        assertThat(callable.requests.stream().map(SearchAllResourcesRequest::getPageToken).toList(), contains("", "1", "2"));
        assertThat(callable.requests.getFirst().getScope(), is(SCOPE));
        assertThat(callable.requests.getFirst().getPageSize(), is(Fetch.PAGE_SIZE));
        assertThat(callable.requests.getFirst().getReadMask().getPathsList(), is(Fetch.READ_MASK));
        Mockito.verify(client).close();
    }

    @Test
    void maxResultsStopsFetchingPages() throws Exception {
        var callable = pages(
            page("1", result("//a/1", "t/A"), result("//a/2", "t/A")),
            page("2", result("//a/3", "t/A"), result("//a/4", "t/A")),
            page("", result("//a/5", "t/A"))
        );
        var client = client(callable);

        var output = task(client).maxResults(Property.ofValue(2)).run(runContextFactory.of());

        assertThat(output.getSize(), is(2L));
        assertThat(output.getTruncated(), is(true));
        assertThat(output.getComplete(), is(false));
        assertThat(callable.requests, hasSize(1));
        Mockito.verify(client).close();
    }

    @Test
    void defaultResourcesAreExcludedUnlessRequested() throws Exception {
        var page = page(
            "",
            result("//compute.googleapis.com/projects/my-project/global/networks/default", "compute.googleapis.com/Network"),
            result("//compute.googleapis.com/projects/my-project/global/networks/prod", "compute.googleapis.com/Network")
        );
        var runContext = runContextFactory.of();

        var withoutDefaults = read(runContext, task(client(pages(page))).run(runContext));
        var withDefaults = read(runContext, task(client(pages(page))).includeDefaults(Property.ofValue(true)).run(runContext));

        assertThat(withoutDefaults.stream().map(CloudResource::isExcluded).toList(), contains(true, false));
        assertThat(withDefaults.stream().map(CloudResource::isExcluded).toList(), contains(false, false));
    }

    @Test
    void recognizesPlatformCreatedDefaults() {
        assertThat(isDefault("compute.googleapis.com/Network", "//compute.googleapis.com/projects/p/global/networks/default"), is(true));
        assertThat(isDefault("compute.googleapis.com/Network", "//compute.googleapis.com/projects/p/global/networks/my-default"), is(false));
        assertThat(isDefault("compute.googleapis.com/Subnetwork", "//compute.googleapis.com/projects/p/regions/us-central1/subnetworks/default"), is(true));
        assertThat(isDefault("compute.googleapis.com/Subnetwork", "//compute.googleapis.com/projects/p/regions/us-central1/subnetworks/app"), is(false));
        assertThat(isDefault("compute.googleapis.com/Firewall", "//compute.googleapis.com/projects/p/global/firewalls/default-allow-ssh"), is(true));
        assertThat(isDefault("compute.googleapis.com/Firewall", "//compute.googleapis.com/projects/p/global/firewalls/default-allow-custom"), is(false));
        assertThat(isDefault("compute.googleapis.com/Route", "//compute.googleapis.com/projects/p/global/routes/default-route-1a2b3c"), is(true));
        assertThat(isDefault("compute.googleapis.com/Route", "//compute.googleapis.com/projects/p/global/routes/to-onprem"), is(false));
        assertThat(isDefault("iam.googleapis.com/ServiceAccount", "//iam.googleapis.com/projects/p/serviceAccounts/123456789012-compute@developer.gserviceaccount.com"), is(true));
        assertThat(isDefault("iam.googleapis.com/ServiceAccount", "//iam.googleapis.com/projects/p/serviceAccounts/my-project@appspot.gserviceaccount.com"), is(true));
        assertThat(isDefault("iam.googleapis.com/ServiceAccount", "//iam.googleapis.com/projects/p/serviceAccounts/deployer@my-project.iam.gserviceaccount.com"), is(false));
        assertThat(isDefault("storage.googleapis.com/Bucket", "//storage.googleapis.com/default"), is(false));
    }

    @Test
    void recognizesDefaultServiceAccountByEmailAttribute() {
        var attributes = Map.<String, Object> of("additionalAttributes", Map.of("email", "123456789012-compute@developer.gserviceaccount.com"));
        var account = CloudResource.builder()
            .id("//iam.googleapis.com/projects/p/serviceAccounts/108234")
            .type("iam.googleapis.com/ServiceAccount")
            .properties(attributes)
            .build();

        assertThat(Fetch.isDefault(account), is(true));
    }

    @Test
    void exactIncludeTypesAreSentAsAssetTypes() throws Exception {
        var callable = pages(page(""));

        task(client(callable))
            .includeTypes(Property.ofValue(List.of("storage.googleapis.com/Bucket", "compute.googleapis.com/Instance")))
            .run(runContextFactory.of());

        assertThat(callable.requests.getFirst().getAssetTypesList(), contains("storage.googleapis.com/Bucket", "compute.googleapis.com/Instance"));
    }

    @Test
    void scopeIsRenderedFromAnExpression() throws Exception {
        var callable = pages(page(""));

        task(client(callable)).scope(Property.ofExpression("projects/{{ 'my-' ~ 'project' }}")).run(runContextFactory.of());

        assertThat(callable.requests.getFirst().getScope(), is(SCOPE));
    }

    @Test
    void proxyAndQuotaProjectAreAppliedToTheAssetClient() throws Exception {
        var credentials = GoogleCredentials.create(new AccessToken("token", null));
        var conn = new GcpConnection(credentials, null, null, new GcpProxy.Resolved(Proxy.Type.HTTP, "127.0.0.1", 3128, "qa", "pw"));
        var task = Fetch.builder().id("fetch").type(Fetch.class.getName()).scope(Property.ofValue(SCOPE)).projectId(Property.ofValue("quota-project")).build();

        try (var client = task.assetServiceClient(runContextFactory.of(), conn)) {
            var provider = (InstantiatingGrpcChannelProvider) client.getSettings().getTransportChannelProvider();
            assertThat(provider.toBuilder().getChannelConfigurator(), is(notNullValue()));
            assertThat(client.getSettings().getQuotaProjectId(), is("quota-project"));
        }
    }

    @Test
    void globIncludeTypesAreFilteredByTheTask() throws Exception {
        var callable = pages(page("", result("//a/1", "storage.googleapis.com/Bucket"), result("//a/2", "compute.googleapis.com/Instance")));
        var runContext = runContextFactory.of();

        var output = task(client(callable))
            .includeTypes(Property.ofValue(List.of("storage.googleapis.com/*")))
            .run(runContext);

        assertThat(callable.requests.getFirst().getAssetTypesList(), is(empty()));
        assertThat(read(runContext, output).stream().map(CloudResource::getId).toList(), contains("//a/1"));
    }

    @Test
    void permissionErrorFailsTheTaskWithAClearMessage() {
        var denied = new FakeCallable(request ->
        {
            throw new PermissionDeniedException(new RuntimeException("caller lacks access"), GrpcStatusCode.of(io.grpc.Status.Code.PERMISSION_DENIED), false);
        });
        var client = client(denied);

        var error = assertThrows(IllegalStateException.class, () -> task(client).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("Permission denied searching resources of 'projects/my-project'"));
        assertThat(error.getMessage(), containsString("cloudasset.assets.searchAllResources"));
        Mockito.verify(client).close();
    }

    @Test
    void notFoundScopeFailsTheTaskWithAClearMessage() {
        var missing = new FakeCallable(request ->
        {
            throw new NotFoundException(new RuntimeException("gone"), GrpcStatusCode.of(io.grpc.Status.Code.NOT_FOUND), false);
        });

        var error = assertThrows(IllegalStateException.class, () -> task(client(missing)).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("Scope 'projects/my-project' was not found"));
    }

    @Test
    void errorAfterTheFirstPageKeepsFetchedResourcesAndReportsPartial() throws Exception {
        var callable = new FakeCallable(request ->
        {
            if (!request.getPageToken().isEmpty()) {
                throw new PermissionDeniedException(new RuntimeException("revoked"), GrpcStatusCode.of(io.grpc.Status.Code.PERMISSION_DENIED), false);
            }
            return page("1", result("//a/1", "t/A"));
        });

        var output = task(client(callable)).run(runContextFactory.of());

        assertThat(output.getSize(), is(1L));
        assertThat(output.getComplete(), is(false));
        assertThat(output.getScopes().getFirst().getStatus(), is(Status.PARTIAL));
        assertThat(output.getScopes().getFirst().getError(), containsString("Permission denied"));
    }

    @Test
    void malformedScopeIsRejected() {
        var error = assertThrows(
            IllegalArgumentException.class,
            () -> task(client(pages(page("")))).scope(Property.ofValue("my-project")).run(runContextFactory.of())
        );

        assertThat(error.getMessage(), containsString("Invalid scope 'my-project'"));
    }

    private static boolean isDefault(String type, String id) {
        return Fetch.isDefault(CloudResource.builder().type(type).id(id).build());
    }

    @Test
    void readMaskUsesProtoFieldNames() {
        var invalid = Stream.concat(Fetch.READ_MASK.stream(), Fetch.PROJECT_READ_MASK.stream())
            .filter(path -> ResourceSearchResult.getDescriptor().findFieldByName(path) == null)
            .toList();

        assertThat(invalid, is(List.of()));
    }
}

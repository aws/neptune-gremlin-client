/*
Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
Licensed under the Apache License, Version 2.0 (the "License").
You may not use this file except in compliance with the License.
A copy of the License is located at
    http://www.apache.org/licenses/LICENSE-2.0
or in the "license" file accompanying this file. This file is distributed
on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
express or implied. See the License for the specific language governing
permissions and limitations under the License.
*/

package software.amazon.neptune.cluster;

import org.apache.tinkerpop.gremlin.driver.EndpointCollection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.services.neptune.NeptuneClient;
import software.amazon.awssdk.services.neptune.model.*;

import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class GetEndpointsFromNeptuneManagementApiTest {

    private static final String CLUSTER_ID = "my-cluster";

    private NeptuneClient neptune;
    private GetEndpointsFromNeptuneManagementApi strategy;

    @BeforeEach
    public void setUp() {
        neptune = mock(NeptuneClient.class);
        strategy = new GetEndpointsFromNeptuneManagementApi(CLUSTER_ID, () -> neptune);
    }

    @Test
    public void shouldBuildClusterMetadataFromClusterAndInstances() {
        givenCluster(member("instance-1", true), member("instance-2", false));
        givenInstances(
                instance("instance-1", "instance-1.example.com", "available", "us-east-1a", "db.r5.large"),
                instance("instance-2", "instance-2.example.com", "available", "us-east-1b", "db.r5.xlarge"),
                instance("instance-3", "instance-3.example.com", "creating", "us-east-1c", "db.r5.large"));
        givenTags("arn:instance-1", tag("app", "social"));
        givenTags("arn:instance-2", tag("neptune:annotation:weight", "10"));
        givenTags("arn:instance-3");

        NeptuneClusterMetadata metadata = strategy.refreshClusterMetadata();

        assertEquals("cluster.example.com", metadata.getClusterEndpoint().getAddress());
        assertEquals("reader.example.com", metadata.getReaderEndpoint().getAddress());

        Map<String, NeptuneInstanceMetadata> instances = byInstanceId(metadata);
        assertEquals(3, instances.size());

        NeptuneInstanceMetadata writer = instances.get("instance-1");
        assertEquals("writer", writer.getRole());
        assertEquals("instance-1.example.com", writer.getAddress());
        assertEquals("available", writer.getStatus());
        assertEquals("us-east-1a", writer.getAvailabilityZone());
        assertEquals("db.r5.large", writer.getInstanceType());
        assertEquals(Collections.singletonMap("app", "social"), writer.getTags());
        assertTrue(writer.getAnnotations().isEmpty());

        NeptuneInstanceMetadata reader = instances.get("instance-2");
        assertEquals("reader", reader.getRole());
        assertEquals("10", reader.getAnnotations().get("weight"));
        assertEquals("10", reader.getTags().get("neptune:annotation:weight"));

        // An instance that isn't yet a member of the cluster has no role
        assertEquals("unknown", instances.get("instance-3").getRole());
    }

    @Test
    public void shouldDescribeInstancesForTheCluster() {
        givenCluster(member("instance-1", true));
        givenInstances(instance("instance-1", "instance-1.example.com", "available", "us-east-1a", "db.r5.large"));
        givenTags("arn:instance-1");

        strategy.refreshClusterMetadata();

        ArgumentCaptor<DescribeDbClustersRequest> clusterRequest = ArgumentCaptor.forClass(DescribeDbClustersRequest.class);
        verify(neptune).describeDBClusters(clusterRequest.capture());
        assertEquals(CLUSTER_ID, clusterRequest.getValue().dbClusterIdentifier());

        ArgumentCaptor<DescribeDbInstancesRequest> instancesRequest = ArgumentCaptor.forClass(DescribeDbInstancesRequest.class);
        verify(neptune).describeDBInstances(instancesRequest.capture());
        Filter filter = instancesRequest.getValue().filters().get(0);
        assertEquals("db-cluster-id", filter.name());
        assertEquals(Collections.singletonList(CLUSTER_ID), filter.values());

        verify(neptune).close();
    }

    @Test
    public void shouldAllowInstanceWithoutEndpoint() {
        givenCluster(member("instance-1", true));
        givenInstances(DBInstance.builder()
                .dbInstanceIdentifier("instance-1")
                .dbInstanceArn("arn:instance-1")
                .dbInstanceStatus("creating")
                .build());
        givenTags("arn:instance-1");

        NeptuneClusterMetadata metadata = strategy.refreshClusterMetadata();

        NeptuneInstanceMetadata instance = byInstanceId(metadata).get("instance-1");
        assertNull(instance.getAddress());
        assertFalse(instance.isAvailable());
    }

    @Test
    public void shouldThrowWhenClusterNotFound() {
        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class)))
                .thenReturn(DescribeDbClustersResponse.builder().dbClusters(Collections.emptyList()).build());

        try {
            strategy.refreshClusterMetadata();
            fail("Expected IllegalStateException");
        } catch (IllegalStateException e) {
            assertEquals("Unable to find cluster my-cluster", e.getMessage());
        }
    }

    @Test
    public void shouldReturnCachedMetadataWhenThrottled() {
        givenCluster(member("instance-1", true));
        givenInstances(instance("instance-1", "instance-1.example.com", "available", "us-east-1a", "db.r5.large"));
        givenTags("arn:instance-1");

        NeptuneClusterMetadata first = strategy.refreshClusterMetadata();

        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class))).thenThrow(throttlingException());

        assertSame(first, strategy.refreshClusterMetadata());
    }

    @Test
    public void shouldRethrowThrottlingWhenNothingCached() {
        NeptuneException throttling = throttlingException();
        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class))).thenThrow(throttling);

        try {
            strategy.refreshClusterMetadata();
            fail("Expected NeptuneException");
        } catch (NeptuneException e) {
            assertSame(throttling, e);
        }
    }

    @Test
    public void shouldRethrowOtherNeptuneExceptionsEvenWhenCached() {
        givenCluster(member("instance-1", true));
        givenInstances(instance("instance-1", "instance-1.example.com", "available", "us-east-1a", "db.r5.large"));
        givenTags("arn:instance-1");
        strategy.refreshClusterMetadata();

        NeptuneException accessDenied = (NeptuneException) NeptuneException.builder()
                .statusCode(403)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").build())
                .build();
        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class))).thenThrow(accessDenied);

        try {
            strategy.refreshClusterMetadata();
            fail("Expected NeptuneException");
        } catch (NeptuneException e) {
            assertSame(accessDenied, e);
        }
    }

    @Test
    public void shouldOnlyCallApiOnceWhenGettingCachedMetadata() {
        givenCluster(member("instance-1", true));
        givenInstances(instance("instance-1", "instance-1.example.com", "available", "us-east-1a", "db.r5.large"));
        givenTags("arn:instance-1");

        NeptuneClusterMetadata first = strategy.getClusterMetadata();
        NeptuneClusterMetadata second = strategy.getClusterMetadata();

        assertSame(first, second);
        verify(neptune, times(1)).describeDBClusters(any(DescribeDbClustersRequest.class));
    }

    @Test
    public void shouldSelectEndpointsFromClusterMetadata() {
        givenCluster(member("instance-1", true), member("instance-2", false));
        givenInstances(
                instance("instance-1", "instance-1.example.com", "available", "us-east-1a", "db.r5.large"),
                instance("instance-2", "instance-2.example.com", "available", "us-east-1b", "db.r5.large"));
        givenTags("arn:instance-1");
        givenTags("arn:instance-2");

        Map<? extends EndpointsSelector, EndpointCollection> endpoints =
                strategy.getEndpoints(Arrays.asList(EndpointsType.Primary, EndpointsType.ReadReplicas), true);

        assertEquals(Collections.singletonList("instance-1.example.com"), addresses(endpoints.get(EndpointsType.Primary)));
        assertEquals(Collections.singletonList("instance-2.example.com"), addresses(endpoints.get(EndpointsType.ReadReplicas)));
    }

    @Test
    public void shouldCloseNeptuneClientWhenRefreshFails() {
        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class))).thenThrow(throttlingException());

        try {
            strategy.refreshClusterMetadata();
            fail("Expected NeptuneException");
        } catch (NeptuneException e) {
            // expected
        }

        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class)))
                .thenReturn(DescribeDbClustersResponse.builder().dbClusters(Collections.emptyList()).build());

        try {
            strategy.refreshClusterMetadata();
            fail("Expected IllegalStateException");
        } catch (IllegalStateException e) {
            // expected
        }

        verify(neptune, times(2)).close();
    }

    @Test
    public void shouldBuildNeptuneClientWithSuppliedHttpClientBuilder() {
        SdkHttpClient.Builder<?> httpClientBuilder = mock(SdkHttpClient.Builder.class);
        when(httpClientBuilder.buildWithDefaults(any())).thenReturn(mock(SdkHttpClient.class));

        GetEndpointsFromNeptuneManagementApi configured = new GetEndpointsFromNeptuneManagementApi(
                CLUSTER_ID,
                "us-east-1",
                StaticCredentialsProvider.create(AwsBasicCredentials.create("AKIDEXAMPLE", "secret")),
                null,
                httpClientBuilder);

        try (NeptuneClient client = configured.createNeptuneClient()) {
            verify(httpClientBuilder).buildWithDefaults(any());
        }
    }

    private void givenCluster(DBClusterMember... members) {
        DBCluster cluster = DBCluster.builder()
                .dbClusterIdentifier(CLUSTER_ID)
                .endpoint("cluster.example.com")
                .readerEndpoint("reader.example.com")
                .dbClusterMembers(members)
                .build();
        when(neptune.describeDBClusters(any(DescribeDbClustersRequest.class)))
                .thenReturn(DescribeDbClustersResponse.builder().dbClusters(cluster).build());
    }

    private void givenInstances(DBInstance... instances) {
        when(neptune.describeDBInstances(any(DescribeDbInstancesRequest.class)))
                .thenReturn(DescribeDbInstancesResponse.builder().dbInstances(instances).build());
    }

    private void givenTags(String arn, Tag... tags) {
        when(neptune.listTagsForResource(ListTagsForResourceRequest.builder().resourceName(arn).build()))
                .thenReturn(ListTagsForResourceResponse.builder().tagList(tags).build());
    }

    private static DBClusterMember member(String instanceId, boolean writer) {
        return DBClusterMember.builder().dbInstanceIdentifier(instanceId).isClusterWriter(writer).build();
    }

    private static DBInstance instance(String instanceId, String address, String status, String az, String type) {
        return DBInstance.builder()
                .dbInstanceIdentifier(instanceId)
                .dbInstanceArn("arn:" + instanceId)
                .endpoint(Endpoint.builder().address(address).build())
                .dbInstanceStatus(status)
                .availabilityZone(az)
                .dbInstanceClass(type)
                .build();
    }

    private static Tag tag(String key, String value) {
        return Tag.builder().key(key).value(value).build();
    }

    private static NeptuneException throttlingException() {
        return (NeptuneException) NeptuneException.builder()
                .statusCode(400)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("Throttling").build())
                .build();
    }

    private static Map<String, NeptuneInstanceMetadata> byInstanceId(NeptuneClusterMetadata metadata) {
        return metadata.getInstances().stream()
                .collect(Collectors.toMap(NeptuneInstanceMetadata::getInstanceId, Function.identity()));
    }

    private static List<String> addresses(EndpointCollection endpoints) {
        return endpoints.stream().map(org.apache.tinkerpop.gremlin.driver.Endpoint::getAddress).collect(Collectors.toList());
    }
}

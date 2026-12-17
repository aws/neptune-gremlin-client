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

package software.amazon.lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.LambdaLogger;
import org.apache.tinkerpop.gremlin.driver.Endpoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.neptune.cluster.ClusterEndpointsRefreshAgent;
import software.amazon.neptune.cluster.NeptuneClusterMetadata;
import software.amazon.neptune.cluster.NeptuneInstanceMetadata;
import software.amazon.neptune.cluster.OnNewClusterMetadata;
import software.amazon.neptune.cluster.SuspendedEndpoints;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

public class NeptuneEndpointsInfoLambdaTest {

    private ClusterEndpointsRefreshAgent refreshAgent;
    private Context context;

    @BeforeEach
    public void setUp() {
        refreshAgent = mock(ClusterEndpointsRefreshAgent.class);
        when(refreshAgent.getClusterMetadata()).thenReturn(clusterMetadata());

        context = mock(Context.class);
        when(context.getLogger()).thenReturn(mock(LambdaLogger.class));
    }

    @Test
    public void shouldReturnClusterMetadataForEmptyRequest() throws Exception {
        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda("none"));

        assertEquals("cluster.example.com", metadata.getClusterEndpoint().getAddress());
        assertEquals("reader.example.com", metadata.getReaderEndpoint().getAddress());
        Map<String, NeptuneInstanceMetadata> instances = byInstanceId(metadata);
        assertEquals(3, instances.size());
        assertEquals("instance-1.example.com", instances.get("instance-1").getAddress());
        assertNoneSuspended(metadata);
    }

    @Test
    public void shouldStartPollingAndAwakeRefreshAgentOnEachRequest() throws Exception {
        NeptuneEndpointsInfoLambda lambda = lambda("none");

        verify(refreshAgent).startPollingNeptuneAPI(any(OnNewClusterMetadata.class), eq(15L), eq(java.util.concurrent.TimeUnit.SECONDS));

        requestClusterMetadata(lambda);
        requestClusterMetadata(lambda);

        verify(refreshAgent, times(2)).awake();
    }

    @Test
    public void shouldReturnLatestMetadataFromRefreshAgent() throws Exception {
        NeptuneEndpointsInfoLambda lambda = lambda("none");

        ArgumentCaptor<OnNewClusterMetadata> onNewClusterMetadata = ArgumentCaptor.forClass(OnNewClusterMetadata.class);
        verify(refreshAgent).startPollingNeptuneAPI(onNewClusterMetadata.capture(), anyLong(), any());
        onNewClusterMetadata.getValue().apply(new NeptuneClusterMetadata()
                .withClusterEndpoint("new-cluster.example.com")
                .withReaderEndpoint("new-reader.example.com")
                .withInstances(Collections.emptyList()));

        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda);

        assertEquals("new-cluster.example.com", metadata.getClusterEndpoint().getAddress());
        assertTrue(metadata.getInstances().isEmpty());
    }

    @Test
    public void shouldSuspendWriter() throws Exception {
        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda("writer"));

        Map<String, NeptuneInstanceMetadata> instances = byInstanceId(metadata);
        assertSuspended(instances.get("instance-1"));
        assertNotSuspended(instances.get("instance-2"));
        assertNotSuspended(instances.get("instance-3"));
        assertSuspended(metadata.getClusterEndpoint());
        assertNotSuspended(metadata.getReaderEndpoint());
    }

    @Test
    public void shouldSuspendReaders() throws Exception {
        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda("reader"));

        Map<String, NeptuneInstanceMetadata> instances = byInstanceId(metadata);
        assertNotSuspended(instances.get("instance-1"));
        assertSuspended(instances.get("instance-2"));
        assertSuspended(instances.get("instance-3"));
        assertNotSuspended(metadata.getClusterEndpoint());
        assertSuspended(metadata.getReaderEndpoint());
    }

    @Test
    public void shouldSuspendAll() throws Exception {
        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda("all"));

        for (NeptuneInstanceMetadata instance : metadata.getInstances()) {
            assertSuspended(instance);
        }
        assertSuspended(metadata.getClusterEndpoint());
        assertSuspended(metadata.getReaderEndpoint());
    }

    @Test
    public void shouldSuspendNamedInstancesByIdOrAddressIgnoringCase() throws Exception {
        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda("INSTANCE-1, instance-3.EXAMPLE.com"));

        Map<String, NeptuneInstanceMetadata> instances = byInstanceId(metadata);
        assertSuspended(instances.get("instance-1"));
        assertNotSuspended(instances.get("instance-2"));
        assertSuspended(instances.get("instance-3"));
        assertNotSuspended(metadata.getClusterEndpoint());
        assertNotSuspended(metadata.getReaderEndpoint());
    }

    @Test
    public void shouldSuspendInstancesTaggedAsSuspended() throws Exception {
        NeptuneClusterMetadata clusterMetadata = clusterMetadata();
        byInstanceId(clusterMetadata).get("instance-2")
                .withTags(Collections.singletonMap("neptune:suspended", "true"));
        when(refreshAgent.getClusterMetadata()).thenReturn(clusterMetadata);

        NeptuneClusterMetadata metadata = requestClusterMetadata(lambda("none"));

        Map<String, NeptuneInstanceMetadata> instances = byInstanceId(metadata);
        assertNotSuspended(instances.get("instance-1"));
        assertSuspended(instances.get("instance-2"));
        assertNotSuspended(instances.get("instance-3"));
    }

    @Test
    public void shouldReturnCommaSeparatedAddressesForLegacyRequest() throws Exception {
        NeptuneEndpointsInfoLambda lambda = lambda("none");

        assertEquals("cluster.example.com", invoke(lambda, "\"ClusterEndpoint\""));
        assertEquals("reader.example.com", invoke(lambda, "\"ReaderEndpoint\""));
        assertEquals("instance-1.example.com", invoke(lambda, "\"Primary\""));
        assertEquals(Arrays.asList("instance-2.example.com", "instance-3.example.com"),
                Arrays.stream(invoke(lambda, "\"ReadReplicas\"").split(",")).sorted().collect(Collectors.toList()));
    }

    @Test
    public void shouldRejectUnknownEndpointsType() throws Exception {
        NeptuneEndpointsInfoLambda lambda = lambda("none");
        assertThrows(IllegalArgumentException.class, () -> invoke(lambda, "\"NotAnEndpointsType\""));
    }

    private NeptuneEndpointsInfoLambda lambda(String suspendedEndpoints) {
        return new NeptuneEndpointsInfoLambda("my-cluster", refreshAgent, 15, suspendedEndpoints);
    }

    private NeptuneClusterMetadata requestClusterMetadata(NeptuneEndpointsInfoLambda lambda) throws Exception {
        return NeptuneClusterMetadata.fromByteArray(invoke(lambda, "\"\"").getBytes(UTF_8));
    }

    private String invoke(NeptuneEndpointsInfoLambda lambda, String payload) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        lambda.handleRequest(new ByteArrayInputStream(payload.getBytes(UTF_8)), output, context);
        return output.toString(UTF_8.name());
    }

    private static NeptuneClusterMetadata clusterMetadata() {
        return new NeptuneClusterMetadata()
                .withClusterEndpoint("cluster.example.com")
                .withReaderEndpoint("reader.example.com")
                .withInstances(Arrays.asList(
                        instance("instance-1", "writer"),
                        instance("instance-2", "reader"),
                        instance("instance-3", "reader")));
    }

    private static NeptuneInstanceMetadata instance(String instanceId, String role) {
        return new NeptuneInstanceMetadata()
                .withInstanceId(instanceId)
                .withRole(role)
                .withAddress(instanceId + ".example.com")
                .withStatus("available")
                .withAvailabilityZone("us-east-1a")
                .withInstanceType("db.r5.large");
    }

    private static Map<String, NeptuneInstanceMetadata> byInstanceId(NeptuneClusterMetadata metadata) {
        return metadata.getInstances().stream()
                .collect(Collectors.toMap(NeptuneInstanceMetadata::getInstanceId, Function.identity()));
    }

    private static void assertNoneSuspended(NeptuneClusterMetadata metadata) {
        for (NeptuneInstanceMetadata instance : metadata.getInstances()) {
            assertNotSuspended(instance);
        }
        assertNotSuspended(metadata.getClusterEndpoint());
        assertNotSuspended(metadata.getReaderEndpoint());
    }

    private static void assertSuspended(Endpoint endpoint) {
        assertEquals(SuspendedEndpoints.SUSPENDED, endpoint.getAnnotations().get(SuspendedEndpoints.STATE_ANNOTATION),
                endpoint.getAddress());
    }

    private static void assertNotSuspended(Endpoint endpoint) {
        assertNull(endpoint.getAnnotations().get(SuspendedEndpoints.STATE_ANNOTATION), endpoint.getAddress());
    }
}

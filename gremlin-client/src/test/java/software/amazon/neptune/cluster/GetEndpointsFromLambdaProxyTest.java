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

import com.evanlennick.retry4j.exception.RetriesExhaustedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.lambda.LambdaClient;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;
import software.amazon.awssdk.services.lambda.model.InvokeResponse;
import software.amazon.awssdk.services.lambda.model.TooManyRequestsException;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class GetEndpointsFromLambdaProxyTest {

    private static final String LAMBDA_NAME = "neptune-endpoints-info";

    private LambdaClient lambda;
    private GetEndpointsFromLambdaProxy strategy;

    @BeforeEach
    public void setUp() {
        lambda = mock(LambdaClient.class);
        strategy = new GetEndpointsFromLambdaProxy(LAMBDA_NAME, lambda);
    }

    @Test
    public void shouldParseClusterMetadataReturnedByLambda() throws Exception {
        NeptuneClusterMetadata expected = clusterMetadata();
        when(lambda.invoke(any(InvokeRequest.class))).thenReturn(success(expected.toJsonString()));

        NeptuneClusterMetadata metadata = strategy.refreshClusterMetadata();

        assertEquals(expected.toJsonString(), metadata.toJsonString());
    }

    @Test
    public void shouldInvokeNamedLambdaWithEmptyStringPayload() throws Exception {
        when(lambda.invoke(any(InvokeRequest.class))).thenReturn(success(clusterMetadata().toJsonString()));

        strategy.refreshClusterMetadata();

        ArgumentCaptor<InvokeRequest> request = ArgumentCaptor.forClass(InvokeRequest.class);
        verify(lambda).invoke(request.capture());
        assertEquals(LAMBDA_NAME, request.getValue().functionName());
        assertEquals("\"\"", request.getValue().payload().asUtf8String());
    }

    @Test
    public void shouldRetryWhenThrottled() throws Exception {
        NeptuneClusterMetadata expected = clusterMetadata();
        when(lambda.invoke(any(InvokeRequest.class)))
                .thenThrow(TooManyRequestsException.builder().message("slow down").build())
                .thenReturn(success(expected.toJsonString()));

        NeptuneClusterMetadata metadata = strategy.refreshClusterMetadata();

        assertEquals(expected.toJsonString(), metadata.toJsonString());
        verify(lambda, times(2)).invoke(any(InvokeRequest.class));
    }

    @Test
    public void shouldRetryWhenLambdaTimesOut() throws Exception {
        NeptuneClusterMetadata expected = clusterMetadata();
        when(lambda.invoke(any(InvokeRequest.class)))
                .thenReturn(functionError("{\"errorMessage\":\"Task timed out after 3.00 seconds\"}"))
                .thenReturn(success(expected.toJsonString()));

        NeptuneClusterMetadata metadata = strategy.refreshClusterMetadata();

        assertEquals(expected.toJsonString(), metadata.toJsonString());
        verify(lambda, times(2)).invoke(any(InvokeRequest.class));
    }

    @Test
    public void shouldGiveUpAfterFiveAttempts() {
        when(lambda.invoke(any(InvokeRequest.class)))
                .thenThrow(TooManyRequestsException.builder().message("slow down").build());

        try {
            strategy.refreshClusterMetadata();
            fail("Expected an exception once retries are exhausted");
        } catch (RetriesExhaustedException e) {
            // retry4j's exception escapes refreshClusterMetadata unwrapped
        }

        verify(lambda, times(5)).invoke(any(InvokeRequest.class));
    }

    @Test
    public void shouldNotRetryOtherFunctionErrors() {
        when(lambda.invoke(any(InvokeRequest.class)))
                .thenReturn(functionError("{\"errorMessage\":\"Unable to find cluster\"}"));

        try {
            strategy.refreshClusterMetadata();
            fail("Expected IllegalStateException");
        } catch (IllegalStateException e) {
            assertTrue(e.getCause().getMessage().contains("Unable to find cluster"));
        }

        verify(lambda, times(1)).invoke(any(InvokeRequest.class));
    }

    @Test
    public void shouldExplainWhenLambdaDoesNotReturnClusterMetadata() {
        // The response a legacy endpoints Lambda returns: a comma-separated list of addresses
        when(lambda.invoke(any(InvokeRequest.class))).thenReturn(success("address-1,address-2"));

        try {
            strategy.refreshClusterMetadata();
            fail("Expected IllegalStateException");
        } catch (IllegalStateException e) {
            assertTrue(e.getMessage().contains(LAMBDA_NAME), e.getMessage());
            assertTrue(e.getMessage().contains("NeptuneClusterMetadata JSON document"), e.getMessage());
        }
    }

    @Test
    public void shouldUseCachedMetadataWithinRefreshInterval() throws Exception {
        when(lambda.invoke(any(InvokeRequest.class))).thenReturn(success(clusterMetadata().toJsonString()));

        NeptuneClusterMetadata first = strategy.getClusterMetadata();
        NeptuneClusterMetadata second = strategy.getClusterMetadata();

        assertSame(first, second);
        verify(lambda, times(1)).invoke(any(InvokeRequest.class));
    }

    @Test
    public void shouldInvokeLambdaOnEveryRefresh() throws Exception {
        when(lambda.invoke(any(InvokeRequest.class))).thenReturn(success(clusterMetadata().toJsonString()));

        strategy.refreshClusterMetadata();
        strategy.refreshClusterMetadata();

        verify(lambda, times(2)).invoke(any(InvokeRequest.class));
    }

    private static NeptuneClusterMetadata clusterMetadata() {
        return new NeptuneClusterMetadata()
                .withClusterEndpoint("cluster.example.com")
                .withReaderEndpoint("reader.example.com")
                .withInstances(Arrays.asList(
                        new NeptuneInstanceMetadata()
                                .withInstanceId("instance-1")
                                .withRole("writer")
                                .withAddress("instance-1.example.com")
                                .withStatus("available")
                                .withAvailabilityZone("us-east-1a")
                                .withInstanceType("db.r5.large"),
                        new NeptuneInstanceMetadata()
                                .withInstanceId("instance-2")
                                .withRole("reader")
                                .withAddress("instance-2.example.com")
                                .withStatus("available")
                                .withAvailabilityZone("us-east-1b")
                                .withInstanceType("db.r5.large")));
    }

    private static InvokeResponse success(String payload) {
        return InvokeResponse.builder().statusCode(200).payload(SdkBytes.fromUtf8String(payload)).build();
    }

    private static InvokeResponse functionError(String payload) {
        return InvokeResponse.builder()
                .statusCode(200)
                .functionError("Unhandled")
                .payload(SdkBytes.fromUtf8String(payload))
                .build();
    }
}

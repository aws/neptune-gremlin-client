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

import io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpVersion;
import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.ClusterSettingsUtil;
import org.apache.tinkerpop.gremlin.driver.DatabaseEndpoint;
import org.apache.tinkerpop.gremlin.driver.EndpointCollection;
import org.apache.tinkerpop.gremlin.driver.RequestInterceptor;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;

import java.util.Arrays;
import java.util.Collections;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Loopback addresses are used as endpoints because the driver resolves contact points when they are added.
 */
public class RequestInterceptorConfiguratorTest {

    private static final int NEPTUNE_PORT = 8182;
    private static final int PROXY_PORT = 80;
    private static final String PROXY_ADDRESS = "127.0.0.9";

    @Test
    public void shouldAddEveryEndpointForDirectConnection() {
        Cluster.Builder builder = Cluster.build();

        configurator(true, null, false, false).apply(builder, endpoints("127.0.0.1", "127.0.0.2"));

        assertEquals(Arrays.asList("127.0.0.1:8182", "127.0.0.2:8182"),
                ClusterSettingsUtil.contactPoints(builder).stream().sorted().collect(Collectors.toList()));
    }

    @Test
    public void shouldAddOnlyProxyForProxyConnection() {
        Cluster.Builder builder = Cluster.build();

        configurator(false, null, false, false).apply(builder, endpoints("127.0.0.1", "127.0.0.2"));

        assertEquals(Collections.singletonList("127.0.0.9:80"), ClusterSettingsUtil.contactPoints(builder));
    }

    @Test
    public void shouldNotConfigureBuilderWhenThereAreNoEndpoints() {
        Cluster.Builder builder = Cluster.build();

        configurator(true, null, false, false).apply(builder, new EndpointCollection());
        configurator(true, null, false, false).apply(builder, null);

        assertTrue(ClusterSettingsUtil.contactPoints(builder).isEmpty());
    }

    @Test
    public void shouldUseSuppliedInterceptor() {
        RequestInterceptor interceptor = request -> request;
        Cluster.Builder builder = Cluster.build();

        configurator(true, interceptor, false, false).apply(builder, endpoints("127.0.0.1"));

        Cluster cluster = builder.create();
        try {
            assertSame(interceptor, ClusterSettingsUtil.requestInterceptor(cluster));
        } finally {
            cluster.close();
        }
    }

    @Test
    public void shouldLeaveHostHeaderForDirectConnectionWithoutIamAuth() {
        FullHttpRequest request = intercept(configurator(true, null, false, false), "127.0.0.1");

        assertEquals("original-host", request.headers().get("Host"));
        assertNull(request.headers().get("Authorization"));
    }

    @Test
    public void shouldSetHostHeaderToEndpointForProxyConnection() {
        FullHttpRequest request = intercept(configurator(false, null, false, false), "127.0.0.1");

        assertEquals("127.0.0.1:8182", request.headers().get("Host"));
        assertNull(request.headers().get("Authorization"));
    }

    @Test
    public void shouldSignRequestWhenIamAuthIsEnabled() {
        FullHttpRequest request = intercept(configurator(true, null, true, false), "127.0.0.1");

        assertEquals("127.0.0.1:8182", request.headers().get("Host"));
        String authorization = request.headers().get("Authorization");
        assertNotNull(authorization);
        assertTrue(authorization.startsWith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"), authorization);
        assertTrue(authorization.contains("/us-east-1/neptune-db/aws4_request"), authorization);
    }

    @Test
    public void shouldRemoveHostHeaderAfterSigningWhenRequested() {
        FullHttpRequest request = intercept(configurator(false, null, true, true), "127.0.0.1");

        assertNull(request.headers().get("Host"));
        assertNotNull(request.headers().get("Authorization"));
    }

    private static FullHttpRequest intercept(RequestInterceptorConfigurator configurator, String endpoint) {
        Cluster.Builder builder = Cluster.build();
        configurator.apply(builder, endpoints(endpoint));

        Cluster cluster = builder.create();
        try {
            UnaryOperator<FullHttpRequest> interceptor = ClusterSettingsUtil.requestInterceptor(cluster);
            FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/gremlin");
            request.headers().add("Host", "original-host");
            return interceptor.apply(request);
        } finally {
            cluster.close();
        }
    }

    private static RequestInterceptorConfigurator configurator(boolean isDirectConnection,
                                                               RequestInterceptor interceptor,
                                                               boolean enableIamAuth,
                                                               boolean removeHostHeader) {
        return new RequestInterceptorConfigurator(
                isDirectConnection,
                interceptor,
                enableIamAuth,
                NEPTUNE_PORT,
                PROXY_PORT,
                PROXY_ADDRESS,
                "us-east-1",
                IamAuthConfig.DEFAULT_PROFILE,
                StaticCredentialsProvider.create(AwsBasicCredentials.create("AKIDEXAMPLE", "secret")),
                removeHostHeader);
    }

    private static EndpointCollection endpoints(String... addresses) {
        return new EndpointCollection(Arrays.stream(addresses)
                .map(a -> new DatabaseEndpoint().withAddress(a))
                .toArray(DatabaseEndpoint[]::new));
    }
}

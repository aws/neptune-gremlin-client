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
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The surefire configuration removes any AWS region from the test environment, so these tests
 * run as they would on a host with no region configured.
 */
public class LBAwareRequestInterceptorTest {

    @Test
    public void shouldNotRequireRegionWhenIamAuthIsDisabled() {
        IamAuthConfig config = IamAuthConfig.builder()
                .addNeptuneEndpoints("neptune-host")
                .setNeptunePort(8182)
                .connectViaLoadBalancer()
                .build();

        LBAwareRequestInterceptor interceptor = new LBAwareRequestInterceptor(config);

        FullHttpRequest request = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/gremlin");
        request.headers().add("Host", "load-balancer");

        FullHttpRequest result = interceptor.apply(request);

        assertEquals("neptune-host:8182", result.headers().get("Host"));
    }
}

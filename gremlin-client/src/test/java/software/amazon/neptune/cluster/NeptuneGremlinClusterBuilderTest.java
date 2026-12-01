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

import org.apache.tinkerpop.gremlin.driver.Cluster;
import org.apache.tinkerpop.gremlin.driver.ClusterSettingsUtil;
import org.apache.tinkerpop.gremlin.driver.GremlinCluster;
import org.junit.Test;

import static org.junit.Assert.*;

public class NeptuneGremlinClusterBuilderTest {

    @Test
    public void shouldDefaultSslHostnameVerificationToFalse() throws Exception {
        GremlinCluster gremlinCluster = NeptuneGremlinClusterBuilder.build()
                .addContactPoint("localhost")
                .create();

        assertSslHostnameVerification(gremlinCluster, false);
    }

    @Test
    public void shouldPassSslHostnameVerificationToEveryCluster() throws Exception {
        GremlinCluster gremlinCluster = NeptuneGremlinClusterBuilder.build()
                .addContactPoint("localhost")
                .sslHostnameVerification(true)
                .create();

        assertSslHostnameVerification(gremlinCluster, true);
    }

    private static void assertSslHostnameVerification(GremlinCluster gremlinCluster, boolean expected) throws Exception {
        try {
            Cluster parent = ClusterSettingsUtil.parentCluster(gremlinCluster);
            Cluster endpoint = ClusterSettingsUtil.endpointCluster(gremlinCluster, "localhost");
            try {
                assertEquals("parent cluster", expected, ClusterSettingsUtil.sslHostnameVerification(parent));
                assertEquals("endpoint cluster", expected, ClusterSettingsUtil.sslHostnameVerification(endpoint));
            } finally {
                parent.close();
                endpoint.close();
            }
        } finally {
            gremlinCluster.close();
        }
    }
}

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

package org.apache.tinkerpop.gremlin.driver;

import java.lang.reflect.Field;
import java.util.Collections;

/**
 * Builds the Clusters a {@link GremlinCluster} would create, without connecting, so tests can check the
 * settings that reach them.
 */
public class ClusterSettingsUtil {

    /** The Cluster built for the parent (no endpoints). */
    public static Cluster parentCluster(GremlinCluster gremlinCluster) throws Exception {
        return clusterFactory(gremlinCluster).createCluster(null);
    }

    /** The Cluster built for a single endpoint. */
    public static Cluster endpointCluster(GremlinCluster gremlinCluster, String address) throws Exception {
        return clusterFactory(gremlinCluster).createCluster(
                new EndpointCollection(Collections.singletonList(new DatabaseEndpoint().withAddress(address))));
    }

    public static boolean sslHostnameVerification(Cluster cluster) {
        return cluster.connectionPoolSettings().sslHostnameVerification;
    }

    private static ClusterFactory clusterFactory(GremlinCluster gremlinCluster) throws Exception {
        Field field = GremlinCluster.class.getDeclaredField("clusterFactory");
        field.setAccessible(true);
        return (ClusterFactory) field.get(gremlinCluster);
    }
}

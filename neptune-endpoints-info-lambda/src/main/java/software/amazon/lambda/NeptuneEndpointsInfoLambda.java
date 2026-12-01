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
import com.amazonaws.services.lambda.runtime.RequestStreamHandler;
import org.apache.tinkerpop.gremlin.driver.Endpoint;
import org.apache.tinkerpop.gremlin.driver.EndpointCollection;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.neptune.cluster.*;
import software.amazon.utils.EnvironmentVariableUtils;
import software.amazon.utils.RegionUtils;

import java.io.*;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.nio.charset.StandardCharsets.UTF_8;

public class NeptuneEndpointsInfoLambda implements RequestStreamHandler {

    private final ClusterEndpointsRefreshAgent refreshAgent;
    private final AtomicReference<NeptuneClusterMetadata> neptuneClusterMetadata = new AtomicReference<>();
    private final String suspendedEndpoints;

    private static final String SUSPENDED_KEY = "neptune:suspended";
    private static final String SUSPENDED_VALUE = "true";

    public NeptuneEndpointsInfoLambda() {
        this(
                EnvironmentVariableUtils.getMandatoryEnv("clusterId"),
                Integer.parseInt(EnvironmentVariableUtils.getOptionalEnv("pollingIntervalSeconds", "15")),
                EnvironmentVariableUtils.getOptionalEnv("suspended", "none")
        );
    }

    public NeptuneEndpointsInfoLambda(String clusterId, int pollingIntervalSeconds, String suspendedEndpoints) {
        this(clusterId,
                ClusterEndpointsRefreshAgent.managementApi(clusterId,
                        RegionUtils.getCurrentRegionName(),
                        DefaultCredentialsProvider.create()),
                pollingIntervalSeconds,
                suspendedEndpoints);
    }

    /**
     * Uses the supplied refresh agent instead of creating one for the cluster. For testing.
     */
    NeptuneEndpointsInfoLambda(String clusterId,
                               ClusterEndpointsRefreshAgent refreshAgent,
                               int pollingIntervalSeconds,
                               String suspendedEndpoints) {

        this.refreshAgent = refreshAgent;
        this.neptuneClusterMetadata.set(refreshAgent.getClusterMetadata());
        this.suspendedEndpoints = suspendedEndpoints.toLowerCase();

        System.out.println(String.format("clusterId: %s", clusterId));
        System.out.println(String.format("pollingIntervalSeconds: %s", pollingIntervalSeconds));
        System.out.println(String.format("suspendedEndpoints: %s", this.suspendedEndpoints));

        refreshAgent.startPollingNeptuneAPI(
                (OnNewClusterMetadata) metadata -> {
                    neptuneClusterMetadata.set(metadata);
                    System.out.println("Refreshed cluster metadata");
                },
                pollingIntervalSeconds,
                TimeUnit.SECONDS);
    }

    @Override
    public void handleRequest(InputStream input, OutputStream output, Context context) throws IOException {

        LambdaLogger logger = context.getLogger();

        EndpointsType endpointsType = null;

        Scanner scanner = new Scanner(input);
        if (scanner.hasNext()) {
            String param = scanner.next().replace("\"", "");
            if (!param.isEmpty()) {
                endpointsType = EndpointsType.valueOf(param);
            }
        }

        try {
            refreshAgent.awake();
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException("Failed to awake refresh agent", e);
        }

        if (endpointsType != null) {
            returnEndpointListForLegacyClient(endpointsType, logger, output);
        } else {
            returnClusterMetadata(logger, output);
        }
    }

    private void returnClusterMetadata(LambdaLogger logger, OutputStream output) throws IOException {

        logger.log("Returning cluster metadata");

        NeptuneClusterMetadata clusterMetadata = addAnnotations(neptuneClusterMetadata.get());
        String results = clusterMetadata.toJsonString();

        logger.log("Results: " + results);

        try (Writer writer = new BufferedWriter(new OutputStreamWriter(output, UTF_8))) {
            writer.write(results);
            writer.flush();
        }
    }

    private void returnEndpointListForLegacyClient(EndpointsType endpointsType,
                                                   LambdaLogger logger,
                                                   OutputStream output) throws IOException {

        logger.log("Returning list of endpoints for EndpointsType: " + endpointsType);

        NeptuneClusterMetadata clusterMetadata = addAnnotations(neptuneClusterMetadata.get());
        EndpointCollection endpoints = endpointsType.getEndpoints(clusterMetadata);

        Collection<String> addresses = new ArrayList<>();
        for (Endpoint endpoint : endpoints) {
            addresses.add(endpoint.getAddress());
        }

        String results = String.join(",", addresses);
        logger.log("Results: " + results);

        try (Writer writer = new BufferedWriter(new OutputStreamWriter(output, UTF_8))) {
            writer.write(results);
            writer.flush();
        }
    }

    private NeptuneClusterMetadata addAnnotations(NeptuneClusterMetadata clusterMetadata) {

        List<String> suspended = Arrays.stream(suspendedEndpoints.split(","))
                .map(String::trim)
                .collect(Collectors.toList());

        for (NeptuneInstanceMetadata instance : clusterMetadata.getInstances()) {
            for (String suspendedEndpoint : suspended) {

                if (suspendedEndpoint.equals("all")) {
                    setSuspended(instance);
                } else if (suspendedEndpoint.equals("writer") && instance.isPrimary()) {
                    setSuspended(instance);
                } else if (suspendedEndpoint.equals("reader") && instance.isReader()) {
                    setSuspended(instance);
                } else if (suspendedEndpoint.equalsIgnoreCase(instance.getAddress())) {
                    setSuspended(instance);
                } else if (suspendedEndpoint.equalsIgnoreCase(instance.getInstanceId())) {
                    setSuspended(instance);
                }
            }

            if (instance.hasTag(SUSPENDED_KEY, SUSPENDED_VALUE)) {
                setSuspended(instance);
            }
        }

        for (String suspendedEndpoint : suspended) {
            if (suspendedEndpoint.equals("all")) {
                setSuspended(clusterMetadata.getClusterEndpoint());
                setSuspended(clusterMetadata.getReaderEndpoint());
            } else if (suspendedEndpoint.equals("writer")) {
                setSuspended(clusterMetadata.getClusterEndpoint());
            } else if (suspendedEndpoint.equals("reader")) {
                setSuspended(clusterMetadata.getReaderEndpoint());
            }
        }

        return clusterMetadata;
    }

    private static void setSuspended(Endpoint endpoint) {
        endpoint.setAnnotation(SuspendedEndpoints.STATE_ANNOTATION, SuspendedEndpoints.SUSPENDED);
    }

}

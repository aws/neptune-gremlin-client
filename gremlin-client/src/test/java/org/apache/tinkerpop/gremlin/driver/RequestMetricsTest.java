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

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RequestMetricsTest {

    @Test
    public void shouldCountSuccessesAndErrors() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");

        metrics.update(10, null);
        metrics.update(30, null);
        metrics.update(20, new TimeoutException());

        assertEquals("address-1", metrics.getAddress());
        assertEquals(2, metrics.getSuccessCount());
        assertEquals(1, metrics.getErrorCount());
        assertEquals(30, metrics.getMaxLatencyMillis());
    }

    @Test
    public void shouldTrackShortestLatency() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");

        metrics.update(20, null);
        metrics.update(10, null);
        metrics.update(30, new TimeoutException());

        assertEquals(10, metrics.getMinLatencyMillis());
    }

    @Test
    public void shouldAverageLatencyOverAllRequests() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");

        metrics.update(10, null);
        metrics.update(20, null);
        metrics.update(60, new TimeoutException());

        assertEquals(30.0, metrics.getAverageLatencyMillis(), 0.001);
    }

    @Test
    public void shouldAverageLatencyWhenEveryRequestFailed() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");

        metrics.update(40, new TimeoutException());

        assertEquals(40.0, metrics.getAverageLatencyMillis(), 0.001);
        assertTrue(metrics.toString().contains("avgMillis: 40.00"), metrics.toString());
    }

    @Test
    public void shouldReportZeroLatencyWhenThereAreNoRequests() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");

        assertEquals(0, metrics.getMinLatencyMillis());
        assertEquals(0, metrics.getMaxLatencyMillis());
        assertEquals(0.0, metrics.getAverageLatencyMillis(), 0.0);
    }

    @Test
    public void shouldGroupErrorsByExceptionClass() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");

        metrics.update(1, new TimeoutException());
        metrics.update(1, new TimeoutException());
        metrics.update(1, new IllegalStateException());

        Map<Class<? extends Throwable>, Long> counts = metrics.getErrors().stream()
                .collect(Collectors.toMap(ErrorMetric::getErrorClass, ErrorMetric::getCount));
        assertEquals(2, counts.size());
        assertEquals(Long.valueOf(2), counts.get(TimeoutException.class));
        assertEquals(Long.valueOf(1), counts.get(IllegalStateException.class));

        String description = metrics.toString();
        assertTrue(description.startsWith("address-1 [succeeded: 0, failed: 3"), description);
        assertTrue(description.contains("TimeoutException: 2"), description);
        assertTrue(description.contains("IllegalStateException: 1"), description);
    }

    @Test
    public void shouldNotListErrorsWhenThereAreNone() {
        EndpointRequestMetrics metrics = new EndpointRequestMetrics("address-1");
        metrics.update(5, null);

        assertTrue(metrics.getErrors().isEmpty());
        assertFalse(metrics.toString().contains("errors"));
    }

    @Test
    public void shouldRecordDurationAgainstAddressRegisteredForTraceId() {
        RequestMetricsCollector collector = collector("address-1", "address-2");
        UUID traceId1 = UUID.randomUUID();
        UUID traceId2 = UUID.randomUUID();

        collector.registerAddressForTraceId(traceId1, "address-1");
        collector.registerAddressForTraceId(traceId2, "address-2");
        collector.registerDurationForTraceId(traceId1, 10, null);
        collector.registerDurationForTraceId(traceId2, 20, new TimeoutException());

        Map<String, EndpointRequestMetrics> metrics = byAddress(collector);
        assertEquals(1, metrics.get("address-1").getSuccessCount());
        assertEquals(0, metrics.get("address-1").getErrorCount());
        assertEquals(0, metrics.get("address-2").getSuccessCount());
        assertEquals(1, metrics.get("address-2").getErrorCount());

        assertEquals(2, collector.totalRequests());
        assertEquals(1, collector.failedRequests());
        assertEquals(0, collector.skippedResponses());
        assertEquals(0, collector.droppedRequests());
    }

    @Test
    public void shouldSkipResponsesWithUnknownTraceIdOrAddress() {
        RequestMetricsCollector collector = collector("address-1");

        collector.registerDurationForTraceId(UUID.randomUUID(), 10, null);

        UUID traceId = UUID.randomUUID();
        collector.registerAddressForTraceId(traceId, "unknown-address");
        collector.registerDurationForTraceId(traceId, 10, null);

        assertEquals(2, collector.skippedResponses());
        assertEquals(0, collector.totalRequests());
    }

    @Test
    public void shouldCountEachResponseOnce() {
        RequestMetricsCollector collector = collector("address-1");
        UUID traceId = UUID.randomUUID();

        collector.registerAddressForTraceId(traceId, "address-1");
        collector.registerDurationForTraceId(traceId, 10, null);
        collector.registerDurationForTraceId(traceId, 10, null);

        assertEquals(1, collector.totalRequests());
        assertEquals(1, collector.skippedResponses());
    }

    @Test
    public void shouldDropOldestTraceIdWhenTooManyAreOutstanding() {
        RequestMetricsCollector collector = collector("address-1");
        UUID oldest = UUID.randomUUID();

        collector.registerAddressForTraceId(oldest, "address-1");
        for (int i = 0; i < 9001; i++) {
            collector.registerAddressForTraceId(UUID.randomUUID(), "address-1");
        }

        assertEquals(1, collector.droppedRequests());

        collector.registerDurationForTraceId(oldest, 10, null);
        assertEquals(1, collector.skippedResponses());
        assertEquals(0, collector.totalRequests());
    }

    private static RequestMetricsCollector collector(String... addresses) {
        Map<String, EndpointRequestMetrics> metrics = new HashMap<>();
        for (String address : addresses) {
            metrics.put(address, new EndpointRequestMetrics(address));
        }
        return new RequestMetricsCollector(metrics);
    }

    private static Map<String, EndpointRequestMetrics> byAddress(RequestMetricsCollector collector) {
        return collector.metrics().stream()
                .collect(Collectors.toMap(EndpointRequestMetrics::getAddress, Function.identity()));
    }
}

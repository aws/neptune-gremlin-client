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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConnectionMetricsTest {

    @Test
    public void shouldCountEachOutcomeSeparately() {
        EndpointConnectionMetrics metrics = new EndpointConnectionMetrics("address-1");
        long start = System.currentTimeMillis();

        metrics.succeeded(start);
        metrics.succeeded(start);
        metrics.unavailable(start);
        metrics.closing(start);
        metrics.dead(start);
        metrics.npe(start);
        metrics.nha(start);

        assertEquals("address-1", metrics.getAddress());
        assertEquals(2, metrics.getSucceededCount());
        assertEquals(1, metrics.getUnavailableCount());
        assertEquals(1, metrics.getClosingCount());
        assertEquals(1, metrics.getDeadCount());
        assertEquals(1, metrics.getNullPointerExceptionCount());
        assertEquals(1, metrics.getNoHostsAvailableCount());
        assertEquals(7, metrics.getTotalAttempts());

        String description = metrics.toString();
        assertTrue(description.startsWith(
                "address-1 [total: 7, succeeded: 2, unavailable: 1, closing: 1, dead: 1, npe: 1, nha: 1"), description);
    }

    @Test
    public void shouldTrackShortestTimeToAcquire() {
        EndpointConnectionMetrics metrics = new EndpointConnectionMetrics("address-1");

        metrics.succeeded(System.currentTimeMillis() - 1000);
        metrics.unavailable(System.currentTimeMillis() - 500);
        metrics.succeeded(System.currentTimeMillis() - 2000);

        long min = metrics.getMinTimeToAcquireMillis();
        assertTrue(min >= 500 && min < 1000, "min was " + min);
    }

    @Test
    public void shouldTrackLongestTimeToAcquire() {
        EndpointConnectionMetrics metrics = new EndpointConnectionMetrics("address-1");

        metrics.succeeded(System.currentTimeMillis() - 50);
        metrics.succeeded(System.currentTimeMillis());

        assertTrue(metrics.getMaxTimeToAcquireMillis() >= 50);
        assertTrue(metrics.getAverageTimeToAcquireMillis() >= 25);
    }

    @Test
    public void shouldReportZeroAverageWhenThereAreNoAttempts() {
        EndpointConnectionMetrics metrics = new EndpointConnectionMetrics("address-1");

        assertEquals(0.0, metrics.getAverageTimeToAcquireMillis(), 0.0);
        assertTrue(metrics.toString().contains("avgMillis: 0.00"), metrics.toString());
    }

    @Test
    public void shouldRecordOutcomesAgainstKnownAddressesOnly() {
        Map<String, EndpointConnectionMetrics> metrics = new HashMap<>();
        metrics.put("address-1", new EndpointConnectionMetrics("address-1"));
        metrics.put("address-2", new EndpointConnectionMetrics("address-2"));
        ConnectionMetricsCollector collector = new ConnectionMetricsCollector(metrics);
        long start = System.currentTimeMillis();

        collector.succeeded("address-1", start);
        collector.unavailable("address-1", start);
        collector.closing("address-2", start);
        collector.dead("address-2", start);
        collector.npe("address-2", start);
        collector.nha("address-2", start);
        collector.succeeded("unknown-address", start);

        assertEquals(1, metrics.get("address-1").getSucceededCount());
        assertEquals(1, metrics.get("address-1").getUnavailableCount());
        assertEquals(1, metrics.get("address-2").getClosingCount());
        assertEquals(1, metrics.get("address-2").getDeadCount());
        assertEquals(1, metrics.get("address-2").getNullPointerExceptionCount());
        assertEquals(1, metrics.get("address-2").getNoHostsAvailableCount());
        assertEquals(6, collector.totalConnectionAttempts());
        assertEquals(2, collector.metrics().size());
    }
}

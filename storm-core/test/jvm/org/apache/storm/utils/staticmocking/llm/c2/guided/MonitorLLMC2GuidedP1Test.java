package org.apache.storm.utils.staticmocking.llm.c2.guided;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import org.apache.storm.generated.ExecutorStats;
import org.apache.storm.generated.ExecutorSummary;
import org.apache.storm.generated.GetInfoOptions;
import org.apache.storm.generated.Nimbus;
import org.apache.storm.generated.TopologyInfo;
import org.apache.storm.thrift.TException;
import org.apache.storm.utils.Monitor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Comprehensive JUnit 5 test suite for {@link Monitor}.
 * <p>
 * Public methods covered:
 * <p>
 * 1. public void metrics(Nimbus.Iface client) throws Exception
 * 2. public void metrics(
 *        Nimbus.Iface client,
 *        long now,
 *        MetricsState state
 *    ) throws Exception
 * 3. public void setInterval(int interval)
 * 4. public void setTopology(String topology)
 * 5. public void setComponent(String component)
 * 6. public void setStream(String stream)
 * 7. public void setWatch(String watch)
 * <p>
 * The MetricsState parameter is a private nested class. Therefore, the
 * overloaded metrics method must be invoked through reflection.
 */
class MonitorLLMC2GuidedP1Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String OTHER_COMPONENT = "other-component";
    private static final String STREAM = "default";
    private static final String ALL_TIME_WINDOW = ":all-time";

    private final PrintStream originalOut = System.out;
    private final PrintStream originalErr = System.err;

    private ByteArrayOutputStream standardOutput;

    private Monitor monitor;
    private Nimbus.Iface client;

    @BeforeEach
    void setUp() {
        monitor = new Monitor();
        client = mock(Nimbus.Iface.class);

        standardOutput = new ByteArrayOutputStream();
        ByteArrayOutputStream standardError = new ByteArrayOutputStream();

        System.setOut(new PrintStream(standardOutput));
        System.setErr(new PrintStream(standardError));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setErr(originalErr);
    }

    /*
     * -------------------------------------------------------------------------
     * Setter tests
     * -------------------------------------------------------------------------
     */

    @Test
    @DisplayName("setInterval stores the supplied interval")
    void setIntervalStoresValue() throws Exception {
        monitor.setInterval(12);

        assertEquals(12, getMonitorField("interval"));
    }

    @Test
    @DisplayName("setInterval accepts zero and leaves validation to metrics")
    void setIntervalAcceptsZero() throws Exception {
        monitor.setInterval(0);

        assertEquals(0, getMonitorField("interval"));
    }

    @Test
    @DisplayName("setInterval accepts negative values and leaves validation to metrics")
    void setIntervalAcceptsNegativeValue() throws Exception {
        monitor.setInterval(-5);

        assertEquals(-5, getMonitorField("interval"));
    }

    @Test
    @DisplayName("setTopology stores the supplied topology")
    void setTopologyStoresValue() throws Exception {
        monitor.setTopology(TOPOLOGY);

        assertEquals(TOPOLOGY, getMonitorField("topology"));
    }

    @Test
    @DisplayName("setTopology accepts null")
    void setTopologyAcceptsNull() throws Exception {
        monitor.setTopology(null);

        assertNull(getMonitorField("topology"));
    }

    @Test
    @DisplayName("setComponent stores the supplied component")
    void setComponentStoresValue() throws Exception {
        monitor.setComponent(COMPONENT);

        assertEquals(COMPONENT, getMonitorField("component"));
    }

    @Test
    @DisplayName("setComponent accepts null")
    void setComponentAcceptsNull() throws Exception {
        monitor.setComponent(null);

        assertNull(getMonitorField("component"));
    }

    @Test
    @DisplayName("setStream stores the supplied stream")
    void setStreamStoresValue() throws Exception {
        monitor.setStream(STREAM);

        assertEquals(STREAM, getMonitorField("stream"));
    }

    @Test
    @DisplayName("setStream accepts null")
    void setStreamAcceptsNull() throws Exception {
        monitor.setStream(null);

        assertNull(getMonitorField("stream"));
    }

    @Test
    @DisplayName("setWatch stores the supplied watch value")
    void setWatchStoresValue() throws Exception {
        monitor.setWatch("emitted");

        assertEquals("emitted", getMonitorField("watch"));
    }

    @Test
    @DisplayName("setWatch accepts null")
    void setWatchAcceptsNull() throws Exception {
        monitor.setWatch(null);

        assertNull(getMonitorField("watch"));
    }

    /*
     * -------------------------------------------------------------------------
     * Configuration validation tests
     * -------------------------------------------------------------------------
     */

    @Test
    @DisplayName("metrics rejects a zero polling interval")
    void metricsRejectsZeroInterval() throws TException {
        configureValidMonitor();
        monitor.setInterval(0);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "poll interval must be positive",
                exception.getMessage()
        );

        verify(client, never()).getTopologyInfoByNameWithOpts(
                any(String.class),
                any(GetInfoOptions.class)
        );
    }

    @Test
    @DisplayName("metrics rejects a negative polling interval")
    void metricsRejectsNegativeInterval() {
        configureValidMonitor();
        monitor.setInterval(-1);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "poll interval must be positive",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("metrics rejects a null topology")
    void metricsRejectsNullTopology() {
        configureValidMonitor();
        monitor.setTopology(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "topology name must be something",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("metrics rejects an empty topology")
    void metricsRejectsEmptyTopology() {
        configureValidMonitor();
        monitor.setTopology("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "topology name must be something",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("metrics rejects a null stream when component is configured")
    void metricsRejectsNullStream() throws TException {
        configureValidMonitor();
        monitor.setStream(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "stream name must be something",
                exception.getMessage()
        );

        verify(client, never()).getTopologyInfoByNameWithOpts(
                any(String.class),
                any(GetInfoOptions.class)
        );
    }

    @Test
    @DisplayName("metrics rejects an empty stream when component is configured")
    void metricsRejectsEmptyStream() {
        configureValidMonitor();
        monitor.setStream("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "stream name must be something",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("metrics rejects a null watch value")
    void metricsRejectsNullWatch() {
        configureValidMonitor();
        monitor.setWatch(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("metrics rejects an empty watch value")
    void metricsRejectsEmptyWatch() {
        configureValidMonitor();
        monitor.setWatch("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("metrics rejects an unsupported watch value")
    void metricsRejectsUnsupportedWatch() {
        configureValidMonitor();
        monitor.setWatch("acked");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage()
        );
    }

    /*
     * -------------------------------------------------------------------------
     * Component discovery tests
     * -------------------------------------------------------------------------
     */

    @Test
    @DisplayName("metrics enters discovery mode when component is null")
    void metricsWithNullComponentPrintsAvailableComponents() throws Exception {
        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);

        ExecutorSummary firstExecutor =
                executorSummary("component-a", null);

        ExecutorSummary secondExecutor =
                executorSummary("component-b", null);

        TopologyInfo info = topologyInfo(
                firstExecutor,
                secondExecutor
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(info);

        monitor.metrics(client);

        String output = output();

        assertTrue(
                output.contains("Available components for " + TOPOLOGY)
        );
        assertTrue(output.contains("component-a"));
        assertTrue(output.contains("component-b"));
        assertTrue(
                output.contains("Please use -m to specify one component")
        );

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        );
    }

    @Test
    @DisplayName("metrics enters discovery mode when component is empty")
    void metricsWithEmptyComponentPrintsAvailableComponents() throws Exception {
        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent("");

        ExecutorSummary executor =
                executorSummary("component-a", null);

        TopologyInfo info = topologyInfo(executor);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(info);

        monitor.metrics(client);

        String output = output();

        assertTrue(output.contains("component-a"));
        assertTrue(
                output.contains("Please use -m to specify one component")
        );
    }

    @Test
    @DisplayName("component discovery does not validate stream or watch")
    void discoveryModeDoesNotValidateStreamOrWatch() throws Exception {
        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);
        monitor.setStream(null);
        monitor.setWatch(null);

        TopologyInfo info = topologyInfo();

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(info);

        monitor.metrics(client);

        assertTrue(
                output().contains(
                        "Please use -m to specify one component"
                )
        );
    }

    @Test
    @DisplayName("discovery mode propagates Nimbus runtime failures")
    void metricsPropagatesNimbusExceptionInDiscoveryMode() throws Exception {
        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);

        RuntimeException nimbusFailure =
                new RuntimeException("Nimbus unavailable");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenThrow(nimbusFailure);

        RuntimeException actual = assertThrows(
                RuntimeException.class,
                () -> monitor.metrics(client)
        );

        assertSame(nimbusFailure, actual);
    }

    /*
     * -------------------------------------------------------------------------
     * Snapshot metrics tests
     * -------------------------------------------------------------------------
     */

    @Test
    @DisplayName("snapshot metrics calculates emitted throughput")
    void metricsSnapshotCalculatesEmittedThroughput() throws Exception {
        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(1_500L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 500L);

        invokeSnapshotMetrics(2_000L, state);

        String output = output();

        assertTrue(
                output.contains(TOPOLOGY + "\t" + COMPONENT)
        );
        assertTrue(
                output.contains("\t1\t" + STREAM + "\t")
        );
        assertTrue(
                output.contains("\t1000\t1000\t1.0")
        );

        assertEquals(
                2_000L,
                getStateLong(state, "getLastTime")
        );
        assertEquals(
                1_500L,
                getStateLong(state, "getLastStatted")
        );
    }

    @Test
    @DisplayName("snapshot metrics calculates transferred throughput")
    void metricsSnapshotCalculatesTransferredThroughput() throws Exception {
        configureValidMonitor();
        monitor.setWatch("transferred");

        ExecutorStats stats =
                statsWithTransferredValue(2_500L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 500L);

        invokeSnapshotMetrics(3_000L, state);

        assertTrue(
                output().contains("\t2000\t2000\t1.0")
        );

        assertEquals(
                3_000L,
                getStateLong(state, "getLastTime")
        );
        assertEquals(
                2_500L,
                getStateLong(state, "getLastStatted")
        );
    }

    @Test
    @DisplayName("snapshot metrics aggregates multiple component executors")
    void metricsAggregatesMultipleComponentExecutors() throws Exception {
        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats firstStats =
                statsWithEmittedValue(400L);

        ExecutorStats secondStats =
                statsWithEmittedValue(600L);

        ExecutorStats ignoredStats =
                statsWithEmittedValue(10_000L);

        ExecutorSummary firstExecutor =
                executorSummary(COMPONENT, firstStats);

        ExecutorSummary secondExecutor =
                executorSummary(COMPONENT, secondStats);

        ExecutorSummary ignoredExecutor =
                executorSummary(OTHER_COMPONENT, ignoredStats);

        TopologyInfo info = topologyInfo(
                firstExecutor,
                secondExecutor,
                ignoredExecutor
        );

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        invokeSnapshotMetrics(2_000L, state);

        String output = output();

        assertTrue(
                output.contains("\t2\t" + STREAM + "\t")
        );
        assertTrue(
                output.contains("\t1000\t1000\t1.0")
        );

        assertEquals(
                1_000L,
                getStateLong(state, "getLastStatted")
        );
    }

    @Test
    @DisplayName("snapshot metrics ignores executors belonging to other components")
    void metricsIgnoresOtherComponents() throws Exception {
        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(100L);

        ExecutorSummary executor =
                executorSummary(OTHER_COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "component: " + COMPONENT + " not found",
                exception.getMessage()
        );

        assertTrue(
                output().contains(
                        "Available components for " + TOPOLOGY
                )
        );
        assertTrue(output().contains(OTHER_COMPONENT));
    }

    @Test
    @DisplayName("snapshot metrics reports a missing component for an empty executor list")
    void metricsReportsMissingComponentForEmptyExecutorList()
            throws Exception {

        configureValidMonitor();

        TopologyInfo info = topologyInfo();

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "component: " + COMPONENT + " not found",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("snapshot metrics reports missing stream when executor stats are null")
    void metricsReportsMissingStreamForNullExecutorStats()
            throws Exception {

        configureValidMonitor();

        ExecutorSummary executor =
                executorSummary(COMPONENT, null);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("snapshot metrics reports missing stream when emitted statistics are null")
    void metricsReportsMissingStreamForNullSelectedStatistics()
            throws Exception {

        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats = mock(ExecutorStats.class);

        doReturn(null)
                .when(stats)
                .get_emitted();

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("snapshot metrics reports missing stream when transferred statistics are null")
    void metricsReportsMissingTransferredStatistics()
            throws Exception {

        configureValidMonitor();
        monitor.setWatch("transferred");

        ExecutorStats stats = mock(ExecutorStats.class);

        doReturn(null)
                .when(stats)
                .get_transferred();

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("snapshot metrics reports missing stream when all-time window is absent")
    void metricsReportsMissingStreamWhenAllTimeWindowIsAbsent()
            throws Exception {

        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats = mock(ExecutorStats.class);

        doReturn(Collections.emptyMap())
                .when(stats)
                .get_emitted();

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("snapshot metrics reports missing stream when stream key is absent")
    void metricsReportsMissingStreamWhenStreamKeyIsAbsent()
            throws Exception {

        configureValidMonitor();
        monitor.setWatch("emitted");

        Map<String, Long> streams = new HashMap<>();
        streams.put("different-stream", 100L);

        Map<String, Map<String, Long>> emitted = new HashMap<>();
        emitted.put(ALL_TIME_WINDOW, streams);

        ExecutorStats stats = mock(ExecutorStats.class);

        doReturn(emitted)
                .when(stats)
                .get_emitted();

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception =
                assertSnapshotMetricsThrows(
                        IllegalArgumentException.class,
                        state
                );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("snapshot metrics returns zero throughput for zero statted delta")
    void metricsReturnsZeroThroughputForZeroStattedDelta()
            throws Exception {

        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(500L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 500L);

        invokeSnapshotMetrics(2_000L, state);

        assertTrue(
                output().contains("\t1000\t0\t0.0")
        );
    }

    @Test
    @DisplayName("snapshot metrics returns zero throughput for zero time delta")
    void metricsReturnsZeroThroughputForZeroTimeDelta()
            throws Exception {

        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(1_000L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(2_000L, 500L);

        invokeSnapshotMetrics(2_000L, state);

        assertTrue(
                output().contains("\t0\t500\t0.0")
        );
    }

    @Test
    @DisplayName("snapshot metrics supports a negative statted delta")
    void metricsSupportsNegativeStattedDelta() throws Exception {
        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(500L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 1_500L);

        invokeSnapshotMetrics(2_000L, state);

        assertTrue(
                output().contains("\t1000\t-1000\t-1.0")
        );
    }

    @Test
    @DisplayName("snapshot metrics supports a fractional throughput")
    void metricsCalculatesFractionalThroughput() throws Exception {
        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(150L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(100L, 100L);

        invokeSnapshotMetrics(200L, state);

        assertTrue(
                output().contains("\t100\t50\t0.5")
        );
    }

    @Test
    @DisplayName("snapshot metrics propagates Nimbus runtime failures")
    void snapshotMetricsPropagatesNimbusException()
            throws Exception {

        configureValidMonitor();

        RuntimeException nimbusFailure =
                new RuntimeException("Nimbus request failed");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenThrow(nimbusFailure);

        Object state = newMetricsState(1_000L, 0L);

        RuntimeException actual =
                assertSnapshotMetricsThrows(
                        RuntimeException.class,
                        state
                );

        assertSame(nimbusFailure, actual);
    }

    @Test
    @DisplayName("snapshot metrics supplies GetInfoOptions to Nimbus")
    void metricsSuppliesGetInfoOptionsToNimbus() throws Exception {
        configureValidMonitor();
        monitor.setWatch("emitted");

        ExecutorStats stats =
                statsWithEmittedValue(100L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(0L, 0L);

        invokeSnapshotMetrics(100L, state);

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        );
    }

    @Test
    @DisplayName("snapshot metrics output contains every expected column")
    void metricsOutputContainsEveryExpectedColumn() throws Exception {
        configureValidMonitor();
        monitor.setWatch("transferred");

        ExecutorStats stats =
                statsWithTransferredValue(200L);

        ExecutorSummary executor =
                executorSummary(COMPONENT, stats);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(100L, 50L);

        invokeSnapshotMetrics(200L, state);

        String[] columns = output().trim().split("\\t");

        assertEquals(7, columns.length);
        assertEquals(TOPOLOGY, columns[0]);
        assertEquals(COMPONENT, columns[1]);
        assertEquals("1", columns[2]);
        assertEquals(STREAM, columns[3]);
        assertEquals("100", columns[4]);
        assertEquals("150", columns[5]);
        assertEquals("1.5", columns[6]);
    }

    @Test
    @DisplayName("MetricsState is not modified when component validation fails")
    void stateIsNotModifiedWhenComponentValidationFails()
            throws Exception {

        configureValidMonitor();

        TopologyInfo info = topologyInfo();

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 500L);

        assertSnapshotMetricsThrows(
                IllegalArgumentException.class,
                state
        );

        assertEquals(
                1_000L,
                getStateLong(state, "getLastTime")
        );
        assertEquals(
                500L,
                getStateLong(state, "getLastStatted")
        );
    }

    @Test
    @DisplayName("MetricsState is not modified when stream validation fails")
    void stateIsNotModifiedWhenStreamValidationFails()
            throws Exception {

        configureValidMonitor();

        ExecutorSummary executor =
                executorSummary(COMPONENT, null);

        TopologyInfo info = topologyInfo(executor);

        stubTopologyInfo(info);

        Object state = newMetricsState(1_000L, 500L);

        assertSnapshotMetricsThrows(
                IllegalArgumentException.class,
                state
        );

        assertEquals(
                1_000L,
                getStateLong(state, "getLastTime")
        );
        assertEquals(
                500L,
                getStateLong(state, "getLastStatted")
        );
    }

    /*
     * -------------------------------------------------------------------------
     * MetricsState tests
     * -------------------------------------------------------------------------
     */

    @Test
    @DisplayName("MetricsState constructor initializes its values")
    void metricsStateConstructorInitializesValues() throws Exception {
        Object state = newMetricsState(100L, 200L);

        assertEquals(
                100L,
                getStateLong(state, "getLastTime")
        );
        assertEquals(
                200L,
                getStateLong(state, "getLastStatted")
        );
    }

    @Test
    @DisplayName("MetricsState setters update its values")
    void metricsStateGettersAndSettersRetainValues() throws Exception {
        Object state = newMetricsState(100L, 200L);

        Class<?> stateClass = state.getClass();

        Method setLastTime = stateClass.getDeclaredMethod(
                "setLastTime",
                long.class
        );

        Method setLastStatted = stateClass.getDeclaredMethod(
                "setLastStatted",
                long.class
        );

        setLastTime.setAccessible(true);
        setLastStatted.setAccessible(true);

        setLastTime.invoke(state, 300L);
        setLastStatted.invoke(state, 400L);

        assertEquals(
                300L,
                getStateLong(state, "getLastTime")
        );
        assertEquals(
                400L,
                getStateLong(state, "getLastStatted")
        );
    }

    /*
     * -------------------------------------------------------------------------
     * Poller tests
     * -------------------------------------------------------------------------
     */

    @Test
    @DisplayName("Poller getters return constructor values")
    void pollerGettersReturnConstructorValues() throws Exception {
        Class<?> pollerClass = nestedClass("Poller");

        Constructor<?> constructor =
                pollerClass.getDeclaredConstructor(
                        long.class,
                        long.class
                );

        constructor.setAccessible(true);

        Object poller = constructor.newInstance(
                100L,
                1_000L
        );

        Method getStartTime =
                pollerClass.getDeclaredMethod("getStartTime");

        Method getPollMs =
                pollerClass.getDeclaredMethod("getPollMs");

        getStartTime.setAccessible(true);
        getPollMs.setAccessible(true);

        assertEquals(100L, getStartTime.invoke(poller));
        assertEquals(1_000L, getPollMs.invoke(poller));
    }

    @Test
    @DisplayName("Poller setters update start time and polling interval")
    void pollerGettersAndSettersRetainValues() throws Exception {
        Class<?> pollerClass = nestedClass("Poller");

        Constructor<?> constructor =
                pollerClass.getDeclaredConstructor(
                        long.class,
                        long.class
                );

        constructor.setAccessible(true);

        Object poller = constructor.newInstance(
                100L,
                1_000L
        );

        Method getStartTime =
                pollerClass.getDeclaredMethod("getStartTime");

        Method setStartTime =
                pollerClass.getDeclaredMethod(
                        "setStartTime",
                        long.class
                );

        Method getPollMs =
                pollerClass.getDeclaredMethod("getPollMs");

        Method setPollMs =
                pollerClass.getDeclaredMethod(
                        "setPollMs",
                        long.class
                );

        getStartTime.setAccessible(true);
        setStartTime.setAccessible(true);
        getPollMs.setAccessible(true);
        setPollMs.setAccessible(true);

        setStartTime.invoke(poller, 200L);
        setPollMs.invoke(poller, 2_000L);

        assertEquals(200L, getStartTime.invoke(poller));
        assertEquals(2_000L, getPollMs.invoke(poller));
    }

    /*
     * -------------------------------------------------------------------------
     * Helper methods
     * -------------------------------------------------------------------------
     */

    private void configureValidMonitor() {
        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch("emitted");
    }

    private Object getMonitorField(String fieldName) throws Exception {
        Field field = Monitor.class.getDeclaredField(fieldName);
        field.setAccessible(true);

        return field.get(monitor);
    }

    private void stubTopologyInfo(TopologyInfo info) throws Exception {
        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(info);
    }

    private TopologyInfo topologyInfo(
            ExecutorSummary... executors
    ) {
        TopologyInfo info = mock(TopologyInfo.class);

        /*
         * doReturn is deliberately used here.
         *
         * These generated Apache Thrift classes may be used while another
         * Mockito stubbing operation is being evaluated. doReturn avoids
         * UnfinishedStubbingException in those situations.
         */
        doReturn(Arrays.asList(executors))
                .when(info)
                .get_executors();

        return info;
    }

    private ExecutorSummary executorSummary(
            String componentId,
            ExecutorStats stats
    ) {
        ExecutorSummary executor = mock(ExecutorSummary.class);

        doReturn(componentId)
                .when(executor)
                .get_component_id();

        doReturn(stats)
                .when(executor)
                .get_stats();

        return executor;
    }

    private ExecutorStats statsWithEmittedValue(
            long value
    ) {
        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Map<String, Long>> emitted =
                statistics(value);

        doReturn(emitted)
                .when(stats)
                .get_emitted();

        return stats;
    }

    private ExecutorStats statsWithTransferredValue(
            long value
    ) {
        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Map<String, Long>> transferred =
                statistics(value);

        doReturn(transferred)
                .when(stats)
                .get_transferred();

        return stats;
    }

    private Map<String, Map<String, Long>> statistics(
            long value
    ) {
        Map<String, Long> streamStatistics = new HashMap<>();
        streamStatistics.put(MonitorLLMC2GuidedP1Test.STREAM, value);

        Map<String, Map<String, Long>> statistics =
                new HashMap<>();

        statistics.put(
                ALL_TIME_WINDOW,
                streamStatistics
        );

        return statistics;
    }

    private Class<?> nestedClass(String simpleName) {
        for (Class<?> nestedClass :
                Monitor.class.getDeclaredClasses()) {

            if (simpleName.equals(nestedClass.getSimpleName())) {
                return nestedClass;
            }
        }

        throw new AssertionError(
                "Nested class not found in "
                        + Monitor.class.getName()
                        + ": "
                        + simpleName
        );
    }

    private Object newMetricsState(
            long lastTime,
            long lastStatted
    ) throws Exception {
        Class<?> stateClass = nestedClass("MetricsState");

        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(
                        long.class,
                        long.class
                );

        constructor.setAccessible(true);

        return constructor.newInstance(
                lastTime,
                lastStatted
        );
    }

    private void invokeSnapshotMetrics(
            long now,
            Object state
    ) throws Exception {
        Method method = Monitor.class.getDeclaredMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                state.getClass()
        );

        method.setAccessible(true);

        try {
            method.invoke(
                    monitor,
                    client,
                    now,
                    state
            );
        } catch (InvocationTargetException exception) {
            Throwable cause = exception.getCause();

            if (cause instanceof Exception) {
                throw (Exception) cause;
            }

            if (cause instanceof Error) {
                throw (Error) cause;
            }

            throw exception;
        }
    }

    private <T extends Throwable> T assertSnapshotMetricsThrows(
            Class<T> expectedType,
            Object state
    ) {
        Throwable thrown = assertThrows(
                Throwable.class,
                () -> invokeSnapshotMetrics(
                        2000L,
                        state
                )
        );

        assertTrue(
                expectedType.isInstance(thrown),
                "Expected exception of type "
                        + expectedType.getName()
                        + " but received "
                        + thrown.getClass().getName()
                        + ": "
                        + thrown.getMessage()
        );

        return expectedType.cast(thrown);
    }

    private long getStateLong(
            Object state,
            String methodName
    ) throws Exception {
        Method method =
                state.getClass().getDeclaredMethod(methodName);

        method.setAccessible(true);

        Object value = method.invoke(state);

        assertNotNull(value);

        return ((Number) value).longValue();
    }

    private String output() {
        return standardOutput.toString(StandardCharsets.UTF_8);
    }
}
package org.apache.storm.utils.staticmocking.llm.c1.zero;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import org.apache.storm.generated.ExecutorStats;
import org.apache.storm.generated.ExecutorSummary;
import org.apache.storm.generated.GetInfoOptions;
import org.apache.storm.generated.Nimbus;
import org.apache.storm.generated.NumErrorsChoice;
import org.apache.storm.generated.TopologyInfo;
import org.apache.storm.utils.Monitor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Comprehensive JUnit 5 tests for {@link Monitor}.
 *
 * <p>The production class contains private helper methods and private nested
 * state classes. Reflection is used where necessary to verify those methods
 * without changing the production implementation.
 */
class MonitorLLMC1ZeroShotP2Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String STREAM = "default";
    private static final String ALL_TIME = ":all-time";

    private PrintStream originalOut;
    private PrintStream originalErr;
    private ByteArrayOutputStream out;

    @BeforeEach
    void setUp() {
        originalOut = System.out;
        originalErr = System.err;

        out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();

        System.setOut(new PrintStream(out, true));
        System.setErr(new PrintStream(err, true));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setErr(originalErr);
        Thread.interrupted();
    }

    @Test
    void metricsShouldRejectNonPositiveInterval() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setInterval(0);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals("poll interval must be positive", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNegativeInterval() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setInterval(-1);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals("poll interval must be positive", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullTopology() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setTopology(null);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals("topology name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyTopology() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setTopology("");

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals("topology name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullStreamWhenComponentIsConfigured() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setStream(null);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals("stream name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyStreamWhenComponentIsConfigured() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setStream("");

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals("stream name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullWatch() {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setWatch(null);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectUnsupportedWatchValue() {
        Monitor monitor = configuredMonitor("invalid-watch");

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        IllegalArgumentException exception =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> monitor.metrics(client));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsNull()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setComponent(null);

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        TopologyInfo topologyInfo =
                topologyInfo(
                        executor("component-a", null),
                        executor("component-b", null),
                        executor("component-a", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        monitor.metrics(client);

        String output = standardOutput();

        assertTrue(output.contains("Available components for " + TOPOLOGY + " :"));
        assertTrue(output.contains("component-a"));
        assertTrue(output.contains("component-b"));
        assertTrue(output.contains("Please use -m to specify one component"));
        assertEquals(1, countOccurrences(output, "component-a"));
        assertEquals(1, countOccurrences(output, "component-b"));

        verify(client, times(1))
                .getTopologyInfoByNameWithOpts(
                        eq(TOPOLOGY), any(GetInfoOptions.class));
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsEmpty()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setComponent("");

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        TopologyInfo topologyInfo =
                topologyInfo(executor("component-a", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        monitor.metrics(client);

        String output = standardOutput();

        assertTrue(output.contains("Available components for " + TOPOLOGY + " :"));
        assertTrue(output.contains("component-a"));
        assertTrue(output.contains("Please use -m to specify one component"));
    }

    @Test
    void topologyRequestShouldDisableErrorRetrieval() throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setComponent(null);

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo());

        monitor.metrics(client);

        ArgumentCaptor<GetInfoOptions> optionsCaptor =
                ArgumentCaptor.forClass(GetInfoOptions.class);

        verify(client)
                .getTopologyInfoByNameWithOpts(
                        eq(TOPOLOGY), optionsCaptor.capture());

        GetInfoOptions options = optionsCaptor.getValue();

        assertNotNull(options);
        assertEquals(NumErrorsChoice.NONE, options.get_num_err_choice());
    }

    @Test
    void singleMetricsPollShouldAggregateTransferredMetricsAndUpdateState()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        ExecutorStats firstStats =
                stats(
                        metricMap(STREAM, 1_500L),
                        metricMap(STREAM, 99_999L));
        ExecutorStats secondStats =
                stats(
                        metricMap(STREAM, 2_500L),
                        metricMap(STREAM, 99_999L));

        TopologyInfo topologyInfo =
                topologyInfo(
                        executor(COMPONENT, firstStats),
                        executor(COMPONENT, secondStats),
                        executor("another-component", firstStats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 1_000L);

        invokeSingleMetricsPoll(monitor, client, 3_000L, state);

        assertEquals(3_000L, invokeLong(state, "getLastTime"));
        assertEquals(4_000L, invokeLong(state, "getLastStatted"));

        String output = standardOutput();

        assertTrue(
                output.contains(
                        TOPOLOGY
                                + "\t"
                                + COMPONENT
                                + "\t2\t"
                                + STREAM
                                + "\t2000\t3000\t1.5"));
    }

    @Test
    void singleMetricsPollShouldAggregateEmittedMetrics() throws Exception {
        Monitor monitor = configuredMonitor("emitted");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        ExecutorStats firstStats =
                stats(
                        metricMap(STREAM, 100L),
                        metricMap(STREAM, 600L));
        ExecutorStats secondStats =
                stats(
                        metricMap(STREAM, 100L),
                        metricMap(STREAM, 400L));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(
                                executor(COMPONENT, firstStats),
                                executor(COMPONENT, secondStats)));

        Object state = newMetricsState(1_000L, 0L);

        invokeSingleMetricsPoll(monitor, client, 2_000L, state);

        assertEquals(1_000L, invokeLong(state, "getLastStatted"));
        assertTrue(
                standardOutput()
                        .contains(
                                TOPOLOGY
                                        + "\t"
                                        + COMPONENT
                                        + "\t2\t"
                                        + STREAM
                                        + "\t1000\t1000\t1.0"));
    }

    @Test
    void singleMetricsPollShouldIgnoreExecutorsFromOtherComponents()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(
                                executor(
                                        COMPONENT,
                                        stats(metricMap(STREAM, 200L), null)),
                                executor(
                                        "other-component",
                                        stats(metricMap(STREAM, 9_999L), null))));

        Object state = newMetricsState(0L, 0L);

        invokeSingleMetricsPoll(monitor, client, 100L, state);

        assertEquals(200L, invokeLong(state, "getLastStatted"));
        assertTrue(
                standardOutput()
                        .contains(
                                TOPOLOGY
                                        + "\t"
                                        + COMPONENT
                                        + "\t1\t"
                                        + STREAM
                                        + "\t100\t200\t2.0"));
    }

    @Test
    void singleMetricsPollShouldCountExecutorWithNullStatsInParallelism()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(
                                executor(COMPONENT, null),
                                executor(
                                        COMPONENT,
                                        stats(metricMap(STREAM, 50L), null))));

        Object state = newMetricsState(0L, 0L);

        invokeSingleMetricsPoll(monitor, client, 100L, state);

        assertTrue(
                standardOutput()
                        .contains(
                                TOPOLOGY
                                        + "\t"
                                        + COMPONENT
                                        + "\t2\t"
                                        + STREAM
                                        + "\t100\t50\t0.5"));
    }

    @Test
    void singleMetricsPollShouldRejectMissingComponentAndPrintComponents()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        monitor.setComponent("missing-component");

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        TopologyInfo topologyInfo =
                topologyInfo(
                        executor(
                                "available-a",
                                stats(metricMap(STREAM, 10L), null)),
                        executor(
                                "available-b",
                                stats(metricMap(STREAM, 20L), null)));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(100L, 50L);

        InvocationTargetException wrapper =
                assertThrows(
                        InvocationTargetException.class,
                        () ->
                                invokeSingleMetricsPollWithoutUnwrapping(
                                        monitor, client, 200L, state));

        assertInstanceOf(IllegalArgumentException.class, wrapper.getCause());
        assertEquals(
                "component: missing-component not found",
                wrapper.getCause().getMessage());

        assertEquals(100L, invokeLong(state, "getLastTime"));
        assertEquals(50L, invokeLong(state, "getLastStatted"));

        String output = standardOutput();
        assertTrue(output.contains("Available components for " + TOPOLOGY + " :"));
        assertTrue(output.contains("available-a"));
        assertTrue(output.contains("available-b"));

        verify(client, times(2))
                .getTopologyInfoByNameWithOpts(
                        eq(TOPOLOGY), any(GetInfoOptions.class));
    }

    @Test
    void singleMetricsPollShouldRejectMissingStream() throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        ExecutorStats stats =
                stats(metricMap("different-stream", 100L), null);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(executor(COMPONENT, stats)));

        Object state = newMetricsState(100L, 50L);

        InvocationTargetException wrapper =
                assertThrows(
                        InvocationTargetException.class,
                        () ->
                                invokeSingleMetricsPollWithoutUnwrapping(
                                        monitor, client, 200L, state));

        assertInstanceOf(IllegalArgumentException.class, wrapper.getCause());
        assertEquals(
                "stream: " + STREAM + " not found",
                wrapper.getCause().getMessage());

        assertEquals(100L, invokeLong(state, "getLastTime"));
        assertEquals(50L, invokeLong(state, "getLastStatted"));
    }

    @Test
    void singleMetricsPollShouldRejectStreamWhenSelectedStatsAreNull()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        ExecutorStats stats = stats(null, metricMap(STREAM, 100L));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(executor(COMPONENT, stats)));

        Object state = newMetricsState(0L, 0L);

        InvocationTargetException wrapper =
                assertThrows(
                        InvocationTargetException.class,
                        () ->
                                invokeSingleMetricsPollWithoutUnwrapping(
                                        monitor, client, 100L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                wrapper.getCause().getMessage());
    }

    @Test
    void singleMetricsPollShouldRejectStreamWhenAllTimeEntryIsMissing()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        Map<String, Map<String, Long>> transferred = new HashMap<>();
        transferred.put("600", Collections.singletonMap(STREAM, 100L));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(
                                executor(
                                        COMPONENT,
                                        stats(transferred, null))));

        Object state = newMetricsState(0L, 0L);

        InvocationTargetException wrapper =
                assertThrows(
                        InvocationTargetException.class,
                        () ->
                                invokeSingleMetricsPollWithoutUnwrapping(
                                        monitor, client, 100L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                wrapper.getCause().getMessage());
    }

    @Test
    void singleMetricsPollShouldAcceptZeroValuedStreamMetric()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(
                                executor(
                                        COMPONENT,
                                        stats(metricMap(STREAM, 0L), null))));

        Object state = newMetricsState(100L, 0L);

        invokeSingleMetricsPoll(monitor, client, 200L, state);

        assertEquals(0L, invokeLong(state, "getLastStatted"));
        assertTrue(
                standardOutput()
                        .contains(
                                TOPOLOGY
                                        + "\t"
                                        + COMPONENT
                                        + "\t1\t"
                                        + STREAM
                                        + "\t100\t0\t0.0"));
    }

    @Test
    void singleMetricsPollShouldReturnZeroThroughputWhenTimeDeltaIsZero()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(
                        topologyInfo(
                                executor(
                                        COMPONENT,
                                        stats(metricMap(STREAM, 200L), null))));

        Object state = newMetricsState(1_000L, 100L);

        invokeSingleMetricsPoll(monitor, client, 1_000L, state);

        assertTrue(
                standardOutput()
                        .contains(
                                TOPOLOGY
                                        + "\t"
                                        + COMPONENT
                                        + "\t1\t"
                                        + STREAM
                                        + "\t0\t100\t0.0"));
    }

    @Test
    void calculateThroughputShouldHandlePositiveNegativeAndZeroValues()
            throws Exception {
        Monitor monitor = new Monitor();

        assertEquals(
                2.5,
                invokeDouble(
                        monitor,
                        new Class<?>[] {long.class, long.class},
                        250L,
                        100L),
                0.000001);

        assertEquals(
                -2.0,
                invokeDouble(
                        monitor,
                        new Class<?>[] {long.class, long.class},
                        -200L,
                        100L),
                0.000001);

        assertEquals(
                0.0,
                invokeDouble(
                        monitor,
                        new Class<?>[] {long.class, long.class},
                        0L,
                        100L),
                0.0);

        assertEquals(
                0.0,
                invokeDouble(
                        monitor,
                        new Class<?>[] {long.class, long.class},
                        100L,
                        0L),
                0.0);
    }

    @Test
    void getComponentsShouldReturnUniqueComponentNames() throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        TopologyInfo topologyInfo =
                topologyInfo(
                        executor("component-a", null),
                        executor("component-b", null),
                        executor("component-a", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        @SuppressWarnings("unchecked")
        HashSet<String> components =
                (HashSet<String>)
                        invokePrivate(
                                monitor,
                                "getComponents",
                                new Class<?>[] {
                                        Nimbus.Iface.class, String.class
                                },
                                client,
                                TOPOLOGY);

        assertEquals(
                new HashSet<>(Arrays.asList("component-a", "component-b")),
                components);
    }

    @Test
    void printMetricsShouldUseTabSeparatedOutput() throws Exception {
        Monitor monitor = configuredMonitor("transferred");

        invokePrivate(
                monitor,
                "printMetrics",
                new Class<?>[] {
                        int.class, long.class, long.class, double.class
                },
                3,
                4_000L,
                8_000L,
                2.0);

        assertEquals(
                TOPOLOGY
                        + "\t"
                        + COMPONENT
                        + "\t3\t"
                        + STREAM
                        + "\t4000\t8000\t2.0"
                        + System.lineSeparator(),
                standardOutput());
    }

    @Test
    void componentMetricsShouldSupportAllAccessorAndMutationMethods()
            throws Exception {
        Object componentMetrics = newComponentMetrics();

        assertEquals(0L, invokeLong(componentMetrics, "getTotalStatted"));
        assertEquals(0, invokeInt(componentMetrics));
        assertFalse(invokeBoolean(componentMetrics));

        invokeNoResult(
                componentMetrics,
                "addToTotalStatted",
                new Class<?>[] {long.class},
                10L);
        invokeNoResult(
                componentMetrics,
                "addToTotalStatted",
                new Class<?>[] {long.class},
                15L);

        invokeNoResult(
                componentMetrics,
                "incrementParallelism",
                new Class<?>[0]);
        invokeNoResult(
                componentMetrics,
                "incrementParallelism",
                new Class<?>[0]);

        invokeNoResult(
                componentMetrics,
                "setStreamFound",
                new Class<?>[] {boolean.class},
                true);

        assertEquals(25L, invokeLong(componentMetrics, "getTotalStatted"));
        assertEquals(2, invokeInt(componentMetrics));
        assertTrue(invokeBoolean(componentMetrics));
    }

    @Test
    void metricsStateShouldSupportConstructorGettersAndSetters()
            throws Exception {
        Object state = newMetricsState(100L, 200L);

        assertEquals(100L, invokeLong(state, "getLastTime"));
        assertEquals(200L, invokeLong(state, "getLastStatted"));

        invokeNoResult(
                state,
                "setLastTime",
                new Class<?>[] {long.class},
                300L);
        invokeNoResult(
                state,
                "setLastStatted",
                new Class<?>[] {long.class},
                400L);

        assertEquals(300L, invokeLong(state, "getLastTime"));
        assertEquals(400L, invokeLong(state, "getLastStatted"));
    }

    @Test
    void pollerShouldSupportConstructorGettersAndSetters()
            throws Exception {
        Object poller = newPoller(100L, 200L);

        assertEquals(100L, invokeLong(poller, "getStartTime"));
        assertEquals(200L, invokeLong(poller, "getPollMs"));

        invokeNoResult(
                poller,
                "setStartTime",
                new Class<?>[] {long.class},
                300L);
        invokeNoResult(
                poller,
                "setPollMs",
                new Class<?>[] {long.class},
                400L);

        assertEquals(300L, invokeLong(poller, "getStartTime"));
        assertEquals(400L, invokeLong(poller, "getPollMs"));
    }

    @Test
    void pollerNextPollShouldReturnCurrentOrLaterTimeWithoutLongDelay()
            throws Exception {
        long before = System.currentTimeMillis();

        /*
         * A start time in the past and a 1 ms polling period ensure that the
         * method exercises its cycle calculation while sleeping for at most
         * approximately one millisecond.
         */
        Object poller = newPoller(before - 10_000L, 1L);

        long result = invokeLong(poller, "nextPoll");
        long after = System.currentTimeMillis();

        assertTrue(result >= before);
        assertTrue(result <= after);
    }

    /*
     * Keep the rest of MonitorLLMC1ZeroShotP2V0Test unchanged.
     *
     * Replace the existing nimbusFailureShouldBePropagatedBySingleMetricsPoll
     * test with this corrected version.
     *
     * Nimbus.Iface#getTopologyInfoByNameWithOpts does not declare the general
     * checked type java.lang.Exception. Mockito therefore rejects thenThrow(new
     * Exception(...)) while configuring the stub. A RuntimeException is valid
     * because unchecked exceptions may be thrown by any Java method.
     */

    @Test
    void nimbusFailureShouldBePropagatedBySingleMetricsPoll()
            throws Exception {
        Monitor monitor = configuredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        RuntimeException nimbusFailure =
                new RuntimeException("Nimbus unavailable");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenThrow(nimbusFailure);

        Object state = newMetricsState(100L, 200L);

        InvocationTargetException wrapper =
                assertThrows(
                        InvocationTargetException.class,
                        () ->
                                invokeSingleMetricsPollWithoutUnwrapping(
                                        monitor, client, 300L, state));

        assertSame(nimbusFailure, wrapper.getCause());
        assertEquals(100L, invokeLong(state, "getLastTime"));
        assertEquals(200L, invokeLong(state, "getLastStatted"));
    }

    @Test
    void validationFailureShouldNotContactNimbus() {
        Monitor monitor = configuredMonitor("unsupported");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        try {
            verify(client, never())
                    .getTopologyInfoByNameWithOpts(
                            any(String.class), any(GetInfoOptions.class));
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }

    private Monitor configuredMonitor(String watch) {
        Monitor monitor = new Monitor();
        monitor.setInterval(4);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch(watch);
        return monitor;
    }

    private TopologyInfo topologyInfo(ExecutorSummary... executors) {
        TopologyInfo info = new TopologyInfo();
        info.set_executors(Arrays.asList(executors));
        return info;
    }

    private ExecutorSummary executor(
            String componentId,
            ExecutorStats statistics) {
        ExecutorSummary executor = new ExecutorSummary();
        executor.set_component_id(componentId);

        if (statistics != null) {
            executor.set_stats(statistics);
        }

        return executor;
    }

    private ExecutorStats stats(
            Map<String, Map<String, Long>> transferred,
            Map<String, Map<String, Long>> emitted) {
        ExecutorStats stats = new ExecutorStats();

        if (transferred != null) {
            stats.set_transferred(transferred);
        }

        if (emitted != null) {
            stats.set_emitted(emitted);
        }

        return stats;
    }

    private Map<String, Map<String, Long>> metricMap(
            String streamName,
            long value) {
        Map<String, Long> streamValues = new HashMap<>();
        streamValues.put(streamName, value);

        Map<String, Map<String, Long>> statistics = new HashMap<>();
        statistics.put(ALL_TIME, streamValues);

        return statistics;
    }

    private Object newMetricsState(long lastTime, long lastStatted)
            throws Exception {
        return newNestedInstance(
                "MetricsState",
                new Class<?>[] {long.class, long.class},
                lastTime,
                lastStatted);
    }

    private Object newComponentMetrics() throws Exception {
        return newNestedInstance(
                "ComponentMetrics",
                new Class<?>[0]);
    }

    private Object newPoller(long startTime, long pollMs) throws Exception {
        return newNestedInstance(
                "Poller",
                new Class<?>[] {long.class, long.class},
                startTime,
                pollMs);
    }

    private Object newNestedInstance(
            String simpleClassName,
            Class<?>[] parameterTypes,
            Object... arguments) throws Exception {
        Class<?> nestedClass = findNestedClass(simpleClassName);
        Constructor<?> constructor =
                nestedClass.getDeclaredConstructor(parameterTypes);
        constructor.setAccessible(true);
        return constructor.newInstance(arguments);
    }

    private Class<?> findNestedClass(String simpleClassName) {
        for (Class<?> nestedClass : Monitor.class.getDeclaredClasses()) {
            if (nestedClass.getSimpleName().equals(simpleClassName)) {
                return nestedClass;
            }
        }

        throw new AssertionError(
                "Nested class not found: " + simpleClassName);
    }

    private void invokeSingleMetricsPoll(
            Monitor monitor,
            Nimbus.Iface client,
            long now,
            Object state) throws Exception {
        try {
            invokeSingleMetricsPollWithoutUnwrapping(
                    monitor, client, now, state);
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

    private void invokeSingleMetricsPollWithoutUnwrapping(
            Monitor monitor,
            Nimbus.Iface client,
            long now,
            Object state) throws Exception {
        Method method =
                Monitor.class.getMethod(
                        "metrics",
                        Nimbus.Iface.class,
                        long.class,
                        findNestedClass("MetricsState"));

        method.invoke(monitor, client, now, state);
    }

    private Object invokePrivate(
            Object target,
            String methodName,
            Class<?>[] parameterTypes,
            Object... arguments) throws Exception {
        Method method =
                target.getClass()
                        .getDeclaredMethod(methodName, parameterTypes);
        method.setAccessible(true);
        return method.invoke(target, arguments);
    }

    private void invokeNoResult(
            Object target,
            String methodName,
            Class<?>[] parameterTypes,
            Object... arguments) throws Exception {
        Method method =
                target.getClass()
                        .getDeclaredMethod(methodName, parameterTypes);
        method.setAccessible(true);
        method.invoke(target, arguments);
    }

    private long invokeLong(Object target, String methodName)
            throws Exception {
        Method method = target.getClass().getDeclaredMethod(methodName);
        method.setAccessible(true);
        return ((Number) method.invoke(target)).longValue();
    }

    private int invokeInt(Object target)
            throws Exception {
        Method method = target.getClass().getDeclaredMethod("getParallelism");
        method.setAccessible(true);
        return ((Number) method.invoke(target)).intValue();
    }

    private boolean invokeBoolean(Object target)
            throws Exception {
        Method method = target.getClass().getDeclaredMethod("isStreamFound");
        method.setAccessible(true);
        return (Boolean) method.invoke(target);
    }

    private double invokeDouble(
            Object target,
            Class<?>[] parameterTypes,
            Object... arguments) throws Exception {
        Method method =
                target.getClass()
                        .getDeclaredMethod("calculateThroughput", parameterTypes);
        method.setAccessible(true);
        return ((Number) method.invoke(target, arguments)).doubleValue();
    }

    private String standardOutput() {
        return out.toString(StandardCharsets.UTF_8);
    }

    private int countOccurrences(String value, String target) {
        int count = 0;
        int index = 0;

        while ((index = value.indexOf(target, index)) >= 0) {
            count++;
            index += target.length();
        }

        return count;
    }
}

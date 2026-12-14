package org.apache.storm.utils.staticmocking.llm.c3.guided;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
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

class MonitorLLMC3GuidedP1Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String STREAM = "default";

    private Monitor monitor;
    private Nimbus.Iface client;

    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOut;

    @BeforeEach
    void setUp() {
        monitor = new Monitor();
        client = mock(Nimbus.Iface.class);

        originalOut = System.out;
        capturedOut = new ByteArrayOutputStream();

        System.setOut(new PrintStream(capturedOut));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);

        /*
         * Pulisce l'eventuale stato di interruzione lasciato dai test
         * relativi a Poller e metrics(Nimbus.Iface).
         */
        Thread.interrupted();
    }

    @Test
    void setIntervalShouldStoreProvidedValue() throws Exception {
        monitor.setInterval(12);

        assertEquals(12, getMonitorField("interval"));
    }

    @Test
    void setIntervalShouldAllowInvalidValueUntilMetricsValidation()
            throws Exception {

        monitor.setInterval(0);

        assertEquals(0, getMonitorField("interval"));
    }

    @Test
    void setTopologyShouldStoreProvidedValue() throws Exception {
        monitor.setTopology(TOPOLOGY);

        assertEquals(TOPOLOGY, getMonitorField("topology"));
    }

    @Test
    void setTopologyShouldAllowNullValueUntilMetricsValidation()
            throws Exception {

        monitor.setTopology(null);

        assertNull(getMonitorField("topology"));
    }

    @Test
    void setComponentShouldStoreProvidedValue() throws Exception {
        monitor.setComponent(COMPONENT);

        assertEquals(COMPONENT, getMonitorField("component"));
    }

    @Test
    void setComponentShouldAllowEmptyValue() throws Exception {
        monitor.setComponent("");

        assertEquals("", getMonitorField("component"));
    }

    @Test
    void setStreamShouldStoreProvidedValue() throws Exception {
        monitor.setStream(STREAM);

        assertEquals(STREAM, getMonitorField("stream"));
    }

    @Test
    void setStreamShouldAllowNullValueUntilMetricsValidation()
            throws Exception {

        monitor.setStream(null);

        assertNull(getMonitorField("stream"));
    }

    @Test
    void setWatchShouldStoreProvidedValue() throws Exception {
        monitor.setWatch("transferred");

        assertEquals("transferred", getMonitorField("watch"));
    }

    @Test
    void setWatchShouldAllowUnsupportedValueUntilMetricsValidation()
            throws Exception {

        monitor.setWatch("invalid-watch");

        assertEquals("invalid-watch", getMonitorField("watch"));
    }

    @Test
    void metricsShouldRejectZeroIntervalBeforeMakingNimbusCall()
            throws Exception {

        monitor.setInterval(0);
        monitor.setTopology(TOPOLOGY);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "poll interval must be positive",
                exception.getMessage());

        verify(client, never()).getTopologyInfoByNameWithOpts(
                any(String.class),
                any(GetInfoOptions.class));
    }

    @Test
    void metricsShouldRejectNegativeInterval() {
        monitor.setInterval(-1);
        monitor.setTopology(TOPOLOGY);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "poll interval must be positive",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullTopology() {
        monitor.setTopology(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "topology name must be something",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyTopology() {
        monitor.setTopology("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "topology name must be something",
                exception.getMessage());
    }

    @Test
    void metricsShouldPrintComponentsAndReturnWhenComponentIsNull()
            throws Exception {

        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor("bolt-a", null),
                executor("spout-a", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        assertDoesNotThrow(() -> monitor.metrics(client));

        String output = output();

        assertTrue(output.contains(
                "Available components for " + TOPOLOGY + " :"));
        assertTrue(output.contains("bolt-a"));
        assertTrue(output.contains("spout-a"));
        assertTrue(output.contains(
                "Please use -m to specify one component"));
    }

    @Test
    void metricsShouldPrintComponentsAndReturnWhenComponentIsEmpty()
            throws Exception {

        monitor.setTopology(TOPOLOGY);
        monitor.setComponent("");

        TopologyInfo topologyInfo = topologyInfo(
                executor("bolt-a", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        assertDoesNotThrow(() -> monitor.metrics(client));

        assertTrue(output().contains(
                "Please use -m to specify one component"));
    }

    @Test
    void metricsShouldRejectNullStreamWhenComponentIsPresent() {
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(null);
        monitor.setWatch("transferred");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "stream name must be something",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyStreamWhenComponentIsPresent() {
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream("");
        monitor.setWatch("transferred");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "stream name must be something",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullWatch() {
        configureMonitor(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectUnsupportedWatchValue() {
        configureMonitor("acked");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsShouldAcceptTransferredWatchAndStopWhenInterrupted()
            throws Exception {

        configureMonitor("transferred");
        monitor.setInterval(1);

        ExecutorStats stats = stats(
                Collections.singletonMap(STREAM, 100L),
                Collections.singletonMap(STREAM, 900L));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Thread.currentThread().interrupt();

        assertDoesNotThrow(() -> monitor.metrics(client));

        assertTrue(Thread.currentThread().isInterrupted());

        String output = output();

        assertTrue(output.contains(
                "topology\tcomponent\tparallelism\tstream\ttime-diff ms"
                        + "\ttransferred\tthroughput (Kt/s)"));

        assertTrue(output.contains(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t1\t"
                        + STREAM));
    }

    @Test
    void metricsShouldAcceptEmittedWatchAndStopWhenInterrupted()
            throws Exception {

        configureMonitor("emitted");
        monitor.setInterval(1);

        ExecutorStats stats = stats(
                Collections.singletonMap(STREAM, 999L),
                Collections.singletonMap(STREAM, 250L));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Thread.currentThread().interrupt();

        assertDoesNotThrow(() -> monitor.metrics(client));

        assertTrue(Thread.currentThread().isInterrupted());

        assertTrue(output().contains(
                "\temitted\tthroughput (Kt/s)"));
    }

    @Test
    void metricsShouldPropagateNimbusException() throws Exception {
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);

        RuntimeException nimbusFailure =
                new RuntimeException("Nimbus unavailable");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenThrow(nimbusFailure);

        RuntimeException actual = assertThrows(
                RuntimeException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "Nimbus unavailable",
                actual.getMessage());
    }

    @Test
    void detailedMetricsShouldAggregateTransferredCountsAndUpdateState()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats firstStats = stats(
                Collections.singletonMap(STREAM, 150L),
                Collections.singletonMap(STREAM, 1_000L));

        ExecutorStats secondStats = stats(
                Collections.singletonMap(STREAM, 200L),
                Collections.singletonMap(STREAM, 2_000L));

        ExecutorStats otherStats = stats(
                Collections.singletonMap(STREAM, 9_999L),
                Collections.singletonMap(STREAM, 9_999L));

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, firstStats),
                executor(COMPONENT, secondStats),
                executor("other-component", otherStats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 100L);

        invokeDetailedMetrics(2_000L, state);

        String output = output();

        assertTrue(
                output.contains(
                        TOPOLOGY + "\t"
                                + COMPONENT + "\t2\t"
                                + STREAM + "\t1000\t250\t0.25"),
                "Output effettivo: " + output);

        assertEquals(
                2_000L,
                invokeLongGetter(state, "getLastTime"));

        assertEquals(
                350L,
                invokeLongGetter(state, "getLastStatted"));

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                argThat(options ->
                        options != null
                                && options.get_num_err_choice()
                                == NumErrorsChoice.NONE));
    }

    @Test
    void detailedMetricsShouldReadEmittedInsteadOfTransferred()
            throws Exception {

        configureMonitor("emitted");

        ExecutorStats stats = stats(
                Collections.singletonMap(STREAM, 900L),
                Collections.singletonMap(STREAM, 70L));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(500L, 20L);

        invokeDetailedMetrics(1_000L, state);

        String output = output();

        assertTrue(
                output.contains(
                        TOPOLOGY + "\t"
                                + COMPONENT + "\t1\t"
                                + STREAM + "\t500\t50\t0.1"),
                "Output effettivo: " + output);
    }

    @Test
    void detailedMetricsShouldReturnZeroThroughputWhenCounterDoesNotChange()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats stats = stats(
                Collections.singletonMap(STREAM, 100L),
                Collections.emptyMap());

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(1_000L, 100L);

        invokeDetailedMetrics(2_000L, state);

        assertTrue(
                output().contains("\t1000\t0\t0.0"),
                "Output effettivo: " + output());
    }

    @Test
    void detailedMetricsShouldReturnZeroThroughputWhenTimeDoesNotChange()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats stats = stats(
                Collections.singletonMap(STREAM, 200L),
                Collections.emptyMap());

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(1_000L, 100L);

        invokeDetailedMetrics(1_000L, state);

        assertTrue(
                output().contains("\t0\t100\t0.0"),
                "Output effettivo: " + output());
    }

    @Test
    void detailedMetricsShouldSupportNegativeCounterDelta()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats stats = stats(
                Collections.singletonMap(STREAM, 50L),
                Collections.emptyMap());

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(1_000L, 100L);

        invokeDetailedMetrics(2_000L, state);

        assertTrue(
                output().contains("\t1000\t-50\t-0.05"),
                "Output effettivo: " + output());

        assertEquals(
                50L,
                invokeLongGetter(state, "getLastStatted"));
    }

    @Test
    void detailedMetricsShouldThrowWhenComponentIsNotFoundAndPrintChoices()
            throws Exception {

        configureMonitor("transferred");

        TopologyInfo topologyInfo = topologyInfo(
                executor("available-bolt", null),
                executor("available-spout", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeDetailedMetrics(2_000L, state));

        assertEquals(
                "component: " + COMPONENT + " not found",
                exception.getMessage());

        String output = output();

        assertTrue(output.contains("available-bolt"));
        assertTrue(output.contains("available-spout"));

        verify(client, times(2)).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class));
    }

    @Test
    void detailedMetricsShouldThrowWhenMatchingComponentHasNullStats()
            throws Exception {

        configureMonitor("transferred");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, null)));

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeDetailedMetrics(2_000L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void detailedMetricsShouldThrowWhenSelectedStatisticsAreNull()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats stats = new ExecutorStats();
        stats.set_transferred(null);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeDetailedMetrics(2_000L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void detailedMetricsShouldThrowWhenAllTimeWindowIsMissing()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats stats = new ExecutorStats();
        stats.set_transferred(new HashMap<>());

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeDetailedMetrics(2_000L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void detailedMetricsShouldThrowWhenRequestedStreamIsMissing()
            throws Exception {

        configureMonitor("transferred");

        ExecutorStats stats = stats(
                Collections.singletonMap("different-stream", 100L),
                Collections.emptyMap());

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo(
                        executor(COMPONENT, stats)));

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeDetailedMetrics(2_000L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void detailedMetricsShouldCountParallelismOnlyForMatchingComponent()
            throws Exception {

        configureMonitor("transferred");

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        stats(
                                Collections.singletonMap(STREAM, 10L),
                                Collections.emptyMap())),
                executor(
                        COMPONENT,
                        stats(
                                Collections.singletonMap(STREAM, 20L),
                                Collections.emptyMap())),
                executor(
                        "other-component",
                        stats(
                                Collections.singletonMap(STREAM, 500L),
                                Collections.emptyMap())));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(0L, 0L);

        invokeDetailedMetrics(1_000L, state);

        assertTrue(
                output().contains(
                        TOPOLOGY + "\t"
                                + COMPONENT + "\t2\t"
                                + STREAM + "\t1000\t30\t0.03"),
                "Output effettivo: " + output());
    }

    @Test
    void detailedMetricsShouldPropagateTopologyRetrievalFailure()
            throws Exception {

        configureMonitor("transferred");

        RuntimeException topologyFailure =
                new RuntimeException("topology lookup failed");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenThrow(topologyFailure);

        Object state = newMetricsState(0L, 0L);

        RuntimeException exception = assertThrows(
                RuntimeException.class,
                () -> invokeDetailedMetrics(1_000L, state));

        assertEquals(
                "topology lookup failed",
                exception.getMessage());
    }

    @Test
    void metricsStateConstructorAndAccessorsShouldStoreAndModifyValues()
            throws Exception {

        Object state = newMetricsState(100L, 200L);

        assertEquals(
                100L,
                invokeLongGetter(state, "getLastTime"));

        assertEquals(
                200L,
                invokeLongGetter(state, "getLastStatted"));

        invokeLongSetter(state, "setLastTime", 300L);
        invokeLongSetter(state, "setLastStatted", 400L);

        assertEquals(
                300L,
                invokeLongGetter(state, "getLastTime"));

        assertEquals(
                400L,
                invokeLongGetter(state, "getLastStatted"));
    }

    @Test
    void metricsStateAccessorsShouldSupportNegativeAndExtremeValues()
            throws Exception {

        Object state = newMetricsState(
                Long.MIN_VALUE,
                Long.MAX_VALUE);

        assertEquals(
                Long.MIN_VALUE,
                invokeLongGetter(state, "getLastTime"));

        assertEquals(
                Long.MAX_VALUE,
                invokeLongGetter(state, "getLastStatted"));

        invokeLongSetter(state, "setLastTime", -1L);
        invokeLongSetter(state, "setLastStatted", 0L);

        assertEquals(
                -1L,
                invokeLongGetter(state, "getLastTime"));

        assertEquals(
                0L,
                invokeLongGetter(state, "getLastStatted"));
    }

    @Test
    void pollerConstructorAndAccessorsShouldStoreAndModifyValues()
            throws Exception {

        Object poller = newPoller(1_000L, 500L);

        assertEquals(
                1_000L,
                invokeLongGetter(poller, "getStartTime"));

        assertEquals(
                500L,
                invokeLongGetter(poller, "getPollMs"));

        invokeLongSetter(poller, "setStartTime", 2_000L);
        invokeLongSetter(poller, "setPollMs", 750L);

        assertEquals(
                2_000L,
                invokeLongGetter(poller, "getStartTime"));

        assertEquals(
                750L,
                invokeLongGetter(poller, "getPollMs"));
    }

    @Test
    void pollerNextPollShouldReturnCurrentOrLaterTime()
            throws Exception {

        long before = System.currentTimeMillis();

        Object poller = newPoller(
                before - 100L,
                1L);

        long result = invokeNextPoll(poller);
        long after = System.currentTimeMillis();

        assertTrue(result >= before);
        assertTrue(result <= after);
    }

    @Test
    void pollerNextPollShouldPropagateInterruption()
            throws Exception {

        Object poller = newPoller(
                System.currentTimeMillis(),
                10_000L);

        Thread.currentThread().interrupt();

        InvocationTargetException wrapper = assertThrows(
                InvocationTargetException.class,
                () -> invokeRawNextPoll(poller));

        assertInstanceOf(InterruptedException.class, wrapper.getCause());

        assertFalse(Thread.currentThread().isInterrupted());
    }

    @Test
    void pollerNextPollShouldFailWhenPollIntervalIsZero()
            throws Exception {

        Object poller = newPoller(
                System.currentTimeMillis(),
                0L);

        InvocationTargetException wrapper = assertThrows(
                InvocationTargetException.class,
                () -> invokeRawNextPoll(poller));

        assertInstanceOf(ArithmeticException.class, wrapper.getCause());
    }

    @Test
    void getTopologyInfoShouldRequestNoErrorsFromNimbus()
            throws Exception {

        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo());

        monitor.metrics(client);

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                argThat(options ->
                        options != null
                                && options.get_num_err_choice()
                                == NumErrorsChoice.NONE));
    }

    private void configureMonitor(String watch) {
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch(watch);
    }

    private Object getMonitorField(String fieldName)
            throws Exception {

        Field field = Monitor.class.getDeclaredField(fieldName);
        field.setAccessible(true);

        return field.get(monitor);
    }

    private String output() {
        return capturedOut.toString(StandardCharsets.UTF_8);
    }

    private static ExecutorSummary executor(
            String componentId,
            ExecutorStats stats) {

        ExecutorSummary executor = new ExecutorSummary();
        executor.set_component_id(componentId);

        if (stats != null) {
            executor.set_stats(stats);
        }

        return executor;
    }

    private static TopologyInfo topologyInfo(
            ExecutorSummary... executors) {

        TopologyInfo topologyInfo = new TopologyInfo();

        List<ExecutorSummary> executorList =
                new ArrayList<>(Arrays.asList(executors));

        topologyInfo.set_executors(executorList);

        return topologyInfo;
    }

    /**
     * Crea le statistiche dell'executor.
     *
     * @param transferredAllTime statistiche transferred per stream
     * @param emittedAllTime statistiche emitted per stream
     * @return statistiche configurate
     */
    private static ExecutorStats stats(
            Map<String, Long> transferredAllTime,
            Map<String, Long> emittedAllTime) {

        ExecutorStats stats = new ExecutorStats();

        Map<String, Map<String, Long>> transferred =
                new HashMap<>();

        transferred.put(
                ":all-time",
                new HashMap<>(transferredAllTime));

        stats.set_transferred(transferred);

        Map<String, Map<String, Long>> emitted =
                new HashMap<>();

        emitted.put(
                ":all-time",
                new HashMap<>(emittedAllTime));

        stats.set_emitted(emitted);

        return stats;
    }

    private static Class<?> nestedClass(String simpleName) {
        for (Class<?> nestedClass : Monitor.class.getDeclaredClasses()) {
            if (nestedClass.getSimpleName().equals(simpleName)) {
                return nestedClass;
            }
        }

        throw new AssertionError(
                "Nested class not found: " + simpleName);
    }

    private static Object newMetricsState(
            long lastTime,
            long lastStatted) throws Exception {

        Class<?> stateClass = nestedClass("MetricsState");

        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(
                        long.class,
                        long.class);

        constructor.setAccessible(true);

        return constructor.newInstance(
                lastTime,
                lastStatted);
    }

    private static Object newPoller(
            long startTime,
            long pollMs) throws Exception {

        Class<?> pollerClass = nestedClass("Poller");

        Constructor<?> constructor =
                pollerClass.getDeclaredConstructor(
                        long.class,
                        long.class);

        constructor.setAccessible(true);

        return constructor.newInstance(
                startTime,
                pollMs);
    }

    private void invokeDetailedMetrics(
            long now,
            Object state) throws Exception {

        Class<?> stateClass = nestedClass("MetricsState");

        Method method = Monitor.class.getDeclaredMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                stateClass);

        method.setAccessible(true);

        try {
            method.invoke(
                    monitor,
                    client,
                    now,
                    state);
        } catch (InvocationTargetException exception) {
            rethrowCause(exception);
        }
    }

    private static long invokeLongGetter(
            Object target,
            String methodName) throws Exception {

        Method method = target.getClass().getDeclaredMethod(
                methodName);

        method.setAccessible(true);

        return ((Number) method.invoke(target)).longValue();
    }

    private static void invokeLongSetter(
            Object target,
            String methodName,
            long value) throws Exception {

        Method method = target.getClass().getDeclaredMethod(
                methodName,
                long.class);

        method.setAccessible(true);
        method.invoke(target, value);
    }

    private static long invokeNextPoll(Object poller)
            throws Exception {

        try {
            return ((Number) invokeRawNextPoll(poller)).longValue();
        } catch (InvocationTargetException exception) {
            rethrowCause(exception);

            throw new AssertionError(
                    "Unreachable statement");
        }
    }

    private static Object invokeRawNextPoll(Object poller)
            throws Exception {

        Method method = poller.getClass().getDeclaredMethod(
                "nextPoll");

        method.setAccessible(true);

        return method.invoke(poller);
    }

    private static void rethrowCause(
            InvocationTargetException exception) throws Exception {

        Throwable cause = exception.getCause();

        if (cause instanceof Exception) {
            throw (Exception) cause;
        }

        if (cause instanceof Error) {
            throw (Error) cause;
        }

        throw new RuntimeException(cause);
    }
}
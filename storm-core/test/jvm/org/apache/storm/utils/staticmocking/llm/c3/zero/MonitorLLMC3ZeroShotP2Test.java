package org.apache.storm.utils.staticmocking.llm.c3.zero;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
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
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
 * Comprehensive tests for {@link Monitor}.
 *
 * <p>Mockito helper calls are evaluated before opening another
 * {@code when(...)} operation. This avoids nested Mockito stubbing, which
 * previously caused UnfinishedStubbingException.</p>
 */
class MonitorLLMC3ZeroShotP2Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String STREAM = "test-stream";

    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOutput;

    @BeforeEach
    void redirectStandardOutput() {
        originalOut = System.out;
        capturedOutput = new ByteArrayOutputStream();
        System.setOut(new PrintStream(
                capturedOutput,
                true,
                StandardCharsets.UTF_8));
    }

    @AfterEach
    void restoreStandardOutputAndInterruptStatus() {
        System.setOut(originalOut);
        Thread.interrupted();
    }

    @Test
    void settersShouldUpdateAllConfigurationFields() throws Exception {
        Monitor monitor = new Monitor();

        monitor.setInterval(12);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch("emitted");

        assertEquals(12, getField(monitor, "interval"));
        assertEquals(TOPOLOGY, getField(monitor, "topology"));
        assertEquals(COMPONENT, getField(monitor, "component"));
        assertEquals(STREAM, getField(monitor, "stream"));
        assertEquals("emitted", getField(monitor, "watch"));
    }

    @Test
    void metricsShouldRejectZeroInterval() {
        Monitor monitor = fullyConfiguredMonitor("transferred");
        monitor.setInterval(0);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals("poll interval must be positive", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNegativeInterval() {
        Monitor monitor = fullyConfiguredMonitor("transferred");
        monitor.setInterval(-1);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals("poll interval must be positive", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullTopology() {
        Monitor monitor = new Monitor();
        monitor.setTopology(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals("topology name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyTopology() {
        Monitor monitor = new Monitor();
        monitor.setTopology("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals("topology name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsNull()
            throws Exception {
        Monitor monitor = new Monitor();
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(null);

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        ExecutorSummary first = executor("component-one", null);
        ExecutorSummary second = executor("component-two", null);
        TopologyInfo info = topologyInfo(first, second);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        monitor.metrics(client);

        String output = output();
        assertTrue(output.contains(
                "Available components for " + TOPOLOGY + " :"));
        assertTrue(output.contains("component-one"));
        assertTrue(output.contains("component-two"));
        assertTrue(output.contains(
                "Please use -m to specify one component"));
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsEmpty()
            throws Exception {
        Monitor monitor = new Monitor();
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent("");

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        ExecutorSummary available = executor("available-component", null);
        TopologyInfo info = topologyInfo(available);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        monitor.metrics(client);

        String output = output();
        assertTrue(output.contains("available-component"));
        assertTrue(output.contains(
                "Please use -m to specify one component"));
    }

    @Test
    void metricsShouldRejectNullStream() {
        Monitor monitor = new Monitor();
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(null);
        monitor.setWatch("transferred");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals("stream name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyStream() {
        Monitor monitor = new Monitor();
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream("");
        monitor.setWatch("transferred");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals("stream name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullWatch() {
        Monitor monitor = fullyConfiguredMonitor(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsShouldRejectUnsupportedWatchValue() {
        Monitor monitor = fullyConfiguredMonitor("acked");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(mock(Nimbus.Iface.class)));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsShouldPerformOneIterationAndStopWhenThreadIsInterrupted()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        ExecutorStats stats = statsWithTransferredCount(50L);
        ExecutorSummary summary = executor(COMPONENT, stats);
        TopologyInfo info = topologyInfo(summary);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Thread.currentThread().interrupt();
        monitor.metrics(client);

        assertTrue(Thread.currentThread().isInterrupted());

        String output = output();
        assertTrue(output.contains(
                "topology\tcomponent\tparallelism\tstream\ttime-diff ms\t"
                        + "transferred\tthroughput (Kt/s)"));
        assertTrue(output.contains(
                TOPOLOGY + "\t" + COMPONENT + "\t1\t" + STREAM + "\t"));
    }

    @Test
    void metricsOverloadShouldAggregateTransferredCountsAndUpdateState()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        ExecutorStats firstStats =
                statsWithTransferredCount(100L);
        ExecutorStats secondStats =
                statsWithTransferredCount(50L);
        ExecutorStats otherStats =
                statsWithTransferredCount(999L);

        ExecutorSummary first = executor(COMPONENT, firstStats);
        ExecutorSummary second = executor(COMPONENT, secondStats);
        ExecutorSummary other =
                executor("other-component", otherStats);
        TopologyInfo info = topologyInfo(first, second, other);

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(1_000L, 90L);

        invokeMetricsOverload(monitor, client, 1_020L, state);

        assertEquals(1_020L, invoke(state, "getLastTime"));
        assertEquals(150L, invoke(state, "getLastStatted"));
        assertTrue(output().contains(
                TOPOLOGY + "\t" + COMPONENT + "\t2\t" + STREAM
                        + "\t20\t60\t3.0"));
    }

    @Test
    void metricsOverloadShouldUseEmittedStatistics() throws Exception {
        Monitor monitor = fullyConfiguredMonitor("emitted");

        Map<String, Map<String, Long>> emitted =
                statistics(STREAM, 80L);
        Map<String, Map<String, Long>> transferred =
                statistics(STREAM, 1_000L);

        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_emitted()).thenReturn(emitted);
        when(stats.get_transferred()).thenReturn(transferred);

        ExecutorSummary summary = executor(COMPONENT, stats);
        TopologyInfo info = topologyInfo(summary);
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(10L, 20L);
        invokeMetricsOverload(monitor, client, 30L, state);

        verify(stats).get_emitted();
        verify(stats, never()).get_transferred();
        assertEquals(80L, invoke(state, "getLastStatted"));
        assertTrue(output().contains("\t20\t60\t3.0"));
    }

    @Test
    void metricsOverloadShouldUseTransferredStatistics() throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        Map<String, Map<String, Long>> transferred =
                statistics(STREAM, 42L);
        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_transferred()).thenReturn(transferred);

        ExecutorSummary summary = executor(COMPONENT, stats);
        TopologyInfo info = topologyInfo(summary);
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(100L, 2L);
        invokeMetricsOverload(monitor, client, 110L, state);

        verify(stats).get_transferred();
        verify(stats, never()).get_emitted();
        assertEquals(42L, invoke(state, "getLastStatted"));
        assertTrue(output().contains("\t10\t40\t4.0"));
    }

    @Test
    void metricsOverloadShouldIgnoreExecutorsFromOtherComponents()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        ExecutorStats matchingStats =
                statsWithTransferredCount(10L);
        ExecutorStats otherStats =
                statsWithTransferredCount(100L);
        ExecutorSummary matching =
                executor(COMPONENT, matchingStats);
        ExecutorSummary other =
                executor("other-component", otherStats);
        TopologyInfo info = topologyInfo(matching, other);

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(0L, 0L);
        invokeMetricsOverload(monitor, client, 10L, state);

        assertEquals(10L, invoke(state, "getLastStatted"));
        assertTrue(output().contains(
                TOPOLOGY + "\t" + COMPONENT + "\t1\t" + STREAM
                        + "\t10\t10\t1.0"));
        verify(otherStats, never()).get_transferred();
    }

    @Test
    void metricsOverloadShouldCountMatchingExecutorWithNullStatsButNotFindStream()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        ExecutorSummary summary = executor(COMPONENT, null);
        TopologyInfo info = topologyInfo(summary);
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeMetricsOverload(
                        monitor, client, 10L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void metricsOverloadShouldRejectMissingStatisticsMap()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_transferred()).thenReturn(null);

        ExecutorSummary summary = executor(COMPONENT, stats);
        TopologyInfo info = topologyInfo(summary);
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeMetricsOverload(
                        monitor, client, 10L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void metricsOverloadShouldRejectMissingAllTimeWindow()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        Map<String, Map<String, Long>> emptyStatistics =
                Collections.emptyMap();
        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_transferred()).thenReturn(emptyStatistics);

        ExecutorSummary summary = executor(COMPONENT, stats);
        TopologyInfo info = topologyInfo(summary);
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeMetricsOverload(
                        monitor, client, 10L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void metricsOverloadShouldRejectMissingStreamEntry()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        Map<String, Map<String, Long>> differentStreamStatistics =
                statistics("different-stream", 10L);
        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_transferred())
                .thenReturn(differentStreamStatistics);

        ExecutorSummary summary = executor(COMPONENT, stats);
        TopologyInfo info = topologyInfo(summary);
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeMetricsOverload(
                        monitor, client, 10L, state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void metricsOverloadShouldPrintComponentsAndRejectMissingComponent()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        ExecutorSummary first = executor("component-one", null);
        ExecutorSummary second = executor("component-two", null);
        TopologyInfo info = topologyInfo(first, second);

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        Object state = newMetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeMetricsOverload(
                        monitor, client, 10L, state));

        assertEquals(
                "component: " + COMPONENT + " not found",
                exception.getMessage());
        assertTrue(output().contains("component-one"));
        assertTrue(output().contains("component-two"));

        verify(client, times(2)).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class));
    }

    @Test
    void getTopologyInfoShouldPassOptionsThatSuppressErrors()
            throws Exception {
        Monitor monitor = new Monitor();
        Nimbus.Iface client = mock(Nimbus.Iface.class);
        TopologyInfo expected = mock(TopologyInfo.class);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class)))
                .thenReturn(expected);

        Object actual = invokePrivate(
                monitor,
                "getTopologyInfo",
                new Class<?>[]{Nimbus.Iface.class, String.class},
                client,
                TOPOLOGY);

        assertSame(expected, actual);

        ArgumentCaptor<GetInfoOptions> optionsCaptor =
                ArgumentCaptor.forClass(GetInfoOptions.class);

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), optionsCaptor.capture());

        assertEquals(
                NumErrorsChoice.NONE,
                optionsCaptor.getValue().get_num_err_choice());
    }

    @Test
    void getComponentsShouldReturnUniqueComponentIds()
            throws Exception {
        Monitor monitor = new Monitor();
        Nimbus.Iface client = mock(Nimbus.Iface.class);

        ExecutorSummary first = executor("first", null);
        ExecutorSummary second = executor("second", null);
        ExecutorSummary duplicate = executor("first", null);
        TopologyInfo info = topologyInfo(first, second, duplicate);

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY), any(GetInfoOptions.class))).thenReturn(info);

        @SuppressWarnings("unchecked")
        Set<String> components = (Set<String>) invokePrivate(
                monitor,
                "getComponents",
                new Class<?>[]{Nimbus.Iface.class, String.class},
                client,
                TOPOLOGY);

        assertEquals(Set.of("first", "second"), components);
    }

    @Test
    void calculateThroughputShouldReturnZeroWhenStattedDeltaIsZero()
            throws Exception {
        Monitor monitor = new Monitor();

        double result = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                0L,
                100L);

        assertEquals(0.0, result);
    }

    @Test
    void calculateThroughputShouldReturnZeroWhenTimeDeltaIsZero()
            throws Exception {
        Monitor monitor = new Monitor();

        double result = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                100L,
                0L);

        assertEquals(0.0, result);
    }

    @Test
    void calculateThroughputShouldCalculatePositiveRatio()
            throws Exception {
        Monitor monitor = new Monitor();

        double result = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                75L,
                25L);

        assertEquals(3.0, result);
    }

    @Test
    void calculateThroughputShouldPreserveNegativeDelta()
            throws Exception {
        Monitor monitor = new Monitor();

        double result = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                -40L,
                20L);

        assertEquals(-2.0, result);
    }

    @Test
    void printMetricsShouldReturnZeroThroughputWhenBothDeltasAreZero()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");
        Object state = newMetricsState(100L, 20L);
        Object componentMetrics = newComponentMetrics(20L, 1, true);

        invokePrivate(
                monitor,
                "printMetrics",
                new Class<?>[]{
                        long.class,
                        metricsStateClass(),
                        componentMetricsClass()
                },
                100L,
                state,
                componentMetrics);

        assertTrue(output().contains("\t0\t0\t0.0"));
        assertEquals(100L, invoke(state, "getLastTime"));
        assertEquals(20L, invoke(state, "getLastStatted"));
    }

    @Test
    void componentMetricsShouldAccumulateAndExposeValues()
            throws Exception {
        Object componentMetrics = newComponentMetrics(0L, 0, false);

        invoke(componentMetrics, "addToTotalStatted", 25L);
        invoke(componentMetrics, "addToTotalStatted", 15L);
        invoke(componentMetrics, "incrementParallelism");
        invoke(componentMetrics, "incrementParallelism");
        invoke(componentMetrics, "markStreamFound");

        assertEquals(40L, invoke(
                componentMetrics, "getTotalStatted"));
        assertEquals(2, invoke(
                componentMetrics, "getParallelism"));
        assertEquals(true, invoke(
                componentMetrics, "isStreamFound"));
    }

    @Test
    void metricsStateShouldExposeAndUpdateState() throws Exception {
        Object state = newMetricsState(10L, 20L);

        assertEquals(10L, invoke(state, "getLastTime"));
        assertEquals(20L, invoke(state, "getLastStatted"));

        invoke(state, "setLastTime", 30L);
        invoke(state, "setLastStatted", 40L);

        assertEquals(30L, invoke(state, "getLastTime"));
        assertEquals(40L, invoke(state, "getLastStatted"));
    }

    @Test
    void pollerShouldExposeAndUpdateConfiguration() throws Exception {
        Object poller = newPoller(100L, 200L);

        assertEquals(100L, invoke(poller, "getStartTime"));
        assertEquals(200L, invoke(poller, "getPollMs"));

        invoke(poller, "setStartTime", 300L);
        invoke(poller, "setPollMs", 400L);

        assertEquals(300L, invoke(poller, "getStartTime"));
        assertEquals(400L, invoke(poller, "getPollMs"));
    }

    @Test
    void pollerNextPollShouldReturnCurrentOrLaterTimeWithoutLongSleep()
            throws Exception {
        long before = System.currentTimeMillis();
        Object poller = newPoller(0L, 1L);

        long result = (long) invoke(poller, "nextPoll");

        assertTrue(result >= before);
        assertTrue(result <= System.currentTimeMillis());
    }

    @Test
    void pollerNextPollShouldPropagateInterruptedException()
            throws Exception {
        Object poller = newPoller(
                System.currentTimeMillis(), 10_000L);

        Thread.currentThread().interrupt();

        InterruptedException exception = assertThrows(
                InterruptedException.class,
                () -> invoke(poller, "nextPoll"));

        assertNotNull(exception);
        assertFalse(Thread.currentThread().isInterrupted());
    }

    @Test
    void getStreamCountShouldReturnNullForNullStats()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");

        Object result = invokePrivate(
                monitor,
                "getStreamCount",
                new Class<?>[]{ExecutorStats.class},
                new Object[]{null});

        assertNull(result);
    }

    @Test
    void collectComponentMetricsShouldReturnZeroValuesForEmptyTopology()
            throws Exception {
        Monitor monitor = fullyConfiguredMonitor("transferred");
        TopologyInfo info = topologyInfo();

        Object componentMetrics = invokePrivate(
                monitor,
                "collectComponentMetrics",
                new Class<?>[]{TopologyInfo.class},
                info);

        assertEquals(0L, invoke(
                componentMetrics, "getTotalStatted"));
        assertEquals(0, invoke(
                componentMetrics, "getParallelism"));
        assertEquals(false, invoke(
                componentMetrics, "isStreamFound"));
    }

    private Monitor fullyConfiguredMonitor(String watch) {
        Monitor monitor = new Monitor();
        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch(watch);
        return monitor;
    }

    private ExecutorSummary executor(
            String componentId,
            ExecutorStats stats) {
        ExecutorSummary summary = mock(ExecutorSummary.class);

        when(summary.get_component_id()).thenReturn(componentId);
        when(summary.get_stats()).thenReturn(stats);

        return summary;
    }

    private TopologyInfo topologyInfo(ExecutorSummary... executors) {
        TopologyInfo info = mock(TopologyInfo.class);
        List<ExecutorSummary> executorList = List.of(executors);

        when(info.get_executors()).thenReturn(executorList);

        return info;
    }

    private ExecutorStats statsWithTransferredCount(
            long count) {
        Map<String, Map<String, Long>> transferredStatistics =
                statistics(MonitorLLMC3ZeroShotP2Test.STREAM, count);
        ExecutorStats stats = mock(ExecutorStats.class);

        when(stats.get_transferred())
                .thenReturn(transferredStatistics);

        return stats;
    }

    private Map<String, Map<String, Long>> statistics(
            String streamName,
            long count) {
        Map<String, Long> streamStatistics = new HashMap<>();
        streamStatistics.put(streamName, count);

        Map<String, Map<String, Long>> statistics = new HashMap<>();
        statistics.put(":all-time", streamStatistics);
        return statistics;
    }

    private Object newMetricsState(
            long lastTime,
            long lastStatted) throws Exception {
        Constructor<?> constructor =
                metricsStateClass().getDeclaredConstructor(
                        long.class, long.class);
        constructor.setAccessible(true);
        return constructor.newInstance(lastTime, lastStatted);
    }

    private Object newComponentMetrics(
            long totalStatted,
            int parallelism,
            boolean streamFound) throws Exception {
        Constructor<?> constructor =
                componentMetricsClass().getDeclaredConstructor();
        constructor.setAccessible(true);

        Object result = constructor.newInstance();
        setField(result, "totalStatted", totalStatted);
        setField(result, "parallelism", parallelism);
        setField(result, "streamFound", streamFound);
        return result;
    }

    private Object newPoller(long startTime, long pollMs)
            throws Exception {
        Class<?> pollerClass = nestedClass("Poller");
        Constructor<?> constructor =
                pollerClass.getDeclaredConstructor(
                        long.class, long.class);
        constructor.setAccessible(true);
        return constructor.newInstance(startTime, pollMs);
    }

    private void invokeMetricsOverload(
            Monitor monitor,
            Nimbus.Iface client,
            long now,
            Object state) throws Exception {
        Method method = Monitor.class.getDeclaredMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                metricsStateClass());

        method.setAccessible(true);

        try {
            method.invoke(monitor, client, now, state);
        } catch (InvocationTargetException exception) {
            rethrowCause(exception);
        }
    }

    private Object invokePrivate(
            Object target,
            String methodName,
            Class<?>[] parameterTypes,
            Object... arguments) throws Exception {
        Method method = target.getClass().getDeclaredMethod(
                methodName, parameterTypes);
        method.setAccessible(true);

        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException exception) {
            return rethrowCause(exception);
        }
    }

    private Object invoke(
            Object target,
            String methodName,
            Object... arguments) throws Exception {
        Method selectedMethod = null;

        for (Method method : target.getClass().getDeclaredMethods()) {
            if (method.getName().equals(methodName)
                    && method.getParameterCount() == arguments.length) {
                selectedMethod = method;
                break;
            }
        }

        if (selectedMethod == null) {
            throw new NoSuchMethodException(methodName);
        }

        selectedMethod.setAccessible(true);

        try {
            return selectedMethod.invoke(target, arguments);
        } catch (InvocationTargetException exception) {
            return rethrowCause(exception);
        }
    }

    private Object rethrowCause(InvocationTargetException exception)
            throws Exception {
        Throwable cause = exception.getCause();

        if (cause instanceof Exception) {
            throw (Exception) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }

        throw new RuntimeException(cause);
    }

    private Object getField(Object target, String fieldName)
            throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(target);
    }

    private void setField(
            Object target,
            String fieldName,
            Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    private Class<?> metricsStateClass() {
        return nestedClass("MetricsState");
    }

    private Class<?> componentMetricsClass() {
        return nestedClass("ComponentMetrics");
    }

    private Class<?> nestedClass(String simpleName) {
        for (Class<?> nestedClass : Monitor.class.getDeclaredClasses()) {
            if (nestedClass.getSimpleName().equals(simpleName)) {
                return nestedClass;
            }
        }

        throw new IllegalStateException(
                "Nested class not found: " + simpleName);
    }

    private String output() {
        return capturedOutput.toString(StandardCharsets.UTF_8);
    }
}
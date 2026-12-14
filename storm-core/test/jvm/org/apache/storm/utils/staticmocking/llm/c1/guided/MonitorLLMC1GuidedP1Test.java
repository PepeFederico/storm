package org.apache.storm.utils.staticmocking.llm.c1.guided;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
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
 * <p>The overload {@code metrics(Nimbus.Iface, long, MetricsState)} cannot be
 * called directly because {@code Monitor.MetricsState} is private. Reflection
 * is therefore used to construct the state object and invoke that overload.</p>
 */
class MonitorLLMC1GuidedP1Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String STREAM = "default";
    private static final String ALL_TIME = ":all-time";

    private Monitor monitor;
    private Nimbus.Iface client;

    private PrintStream originalOut;
    private ByteArrayOutputStream capturedOutput;

    @BeforeEach
    void setUp() {
        monitor = new Monitor();
        client = mock(Nimbus.Iface.class);

        originalOut = System.out;
        capturedOutput = new ByteArrayOutputStream();

        System.setOut(
                new PrintStream(
                        capturedOutput,
                        true,
                        StandardCharsets.UTF_8));

        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch("emitted");
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
    }

    @Test
    void metricsWithMissingComponentPrintsAvailableComponentsAndReturns()
            throws Exception {

        monitor.setComponent(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor("component-a", null),
                executor("component-b", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        monitor.metrics(client);

        String output = output();

        assertTrue(
                output.contains(
                        "Available components for " + TOPOLOGY + " :"));
        assertTrue(output.contains("component-a"));
        assertTrue(output.contains("component-b"));
        assertTrue(
                output.contains(
                        "Please use -m to specify one component"));

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class));
    }

    @Test
    void metricsWithEmptyComponentPrintsAvailableComponentsAndReturns()
            throws Exception {

        monitor.setComponent("");

        TopologyInfo topologyInfo = topologyInfo(
                executor("component-a", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        monitor.metrics(client);

        String output = output();

        assertTrue(output.contains("component-a"));
        assertTrue(
                output.contains(
                        "Please use -m to specify one component"));
    }

    @Test
    void metricsRejectsZeroIntervalBeforeContactingNimbus() {
        monitor.setInterval(0);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "poll interval must be positive",
                exception.getMessage());
    }

    @Test
    void metricsRejectsNegativeInterval() {
        monitor.setInterval(-1);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "poll interval must be positive",
                exception.getMessage());
    }

    @Test
    void metricsRejectsNullTopology() {
        monitor.setTopology(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "topology name must be something",
                exception.getMessage());
    }

    @Test
    void metricsRejectsEmptyTopology() {
        monitor.setTopology("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "topology name must be something",
                exception.getMessage());
    }

    @Test
    void metricsRejectsNullStreamWhenComponentIsConfigured() {
        monitor.setStream(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "stream name must be something",
                exception.getMessage());
    }

    @Test
    void metricsRejectsEmptyStreamWhenComponentIsConfigured() {
        monitor.setStream("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "stream name must be something",
                exception.getMessage());
    }

    @Test
    void metricsRejectsNullWatch() {
        monitor.setWatch(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsRejectsUnsupportedWatchValue() {
        monitor.setWatch("acked");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client));

        assertEquals(
                "watch item must either be transferred or emitted",
                exception.getMessage());
    }

    @Test
    void metricsCollectsEmittedMetricAndPrintsExpectedResult()
            throws Throwable {

        ExecutorStats stats =
                statsWithEmittedMetric(STREAM, 5_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 3_000L);

        invokeSingleMetricsPoll(client, 3_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "2000\t"
                        + "2000\t"
                        + "1.0";

        assertTrue(output().contains(expectedLine));
        assertEquals(3_000L, getStateLastTime(state));
        assertEquals(5_000L, getStateLastStatted(state));
    }

    @Test
    void metricsCollectsTransferredMetricWhenTransferredIsSelected()
            throws Throwable {

        monitor.setWatch("transferred");

        ExecutorStats stats =
                statsWithTransferredMetric();

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 500L);

        invokeSingleMetricsPoll(client, 2_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "2000\t"
                        + "2.0";

        assertTrue(output().contains(expectedLine));
        assertEquals(2_000L, getStateLastTime(state));
        assertEquals(2_500L, getStateLastStatted(state));
    }

    @Test
    void metricsAggregatesMetricsFromMultipleExecutors()
            throws Throwable {

        ExecutorStats firstStats =
                statsWithEmittedMetric(STREAM, 1_000L);
        ExecutorStats secondStats =
                statsWithEmittedMetric(STREAM, 2_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, firstStats),
                executor(COMPONENT, secondStats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 0L);

        invokeSingleMetricsPoll(client, 2_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "3000\t"
                        + "3.0";

        assertTrue(output().contains(expectedLine));
        assertEquals(3_000L, getStateLastStatted(state));
    }

    @Test
    void metricsIgnoresExecutorsBelongingToOtherComponents()
            throws Throwable {

        ExecutorStats selectedStats =
                statsWithEmittedMetric(STREAM, 1_500L);
        ExecutorStats otherStats =
                statsWithEmittedMetric(STREAM, 9_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, selectedStats),
                executor("other-component", otherStats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 500L);

        invokeSingleMetricsPoll(client, 2_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "1000\t"
                        + "1.0";

        assertTrue(output().contains(expectedLine));
        assertFalse(output().contains("\t2\t" + STREAM));
    }

    @Test
    void metricsCountsExecutorParallelismEvenWhenOneExecutorHasNullStats()
            throws Throwable {

        ExecutorStats validStats =
                statsWithEmittedMetric(STREAM, 2_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, null),
                executor(COMPONENT, validStats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 1_000L);

        invokeSingleMetricsPoll(client, 2_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "1000\t"
                        + "1.0";

        assertTrue(output().contains(expectedLine));
    }

    @Test
    void metricsThrowsWhenComponentDoesNotExistAndPrintsComponents()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor("component-a", null),
                executor("component-b", null));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeSingleMetricsPoll(
                        client,
                        2_000L,
                        state));

        assertEquals(
                "component: " + COMPONENT + " not found",
                exception.getMessage());

        assertTrue(
                output().contains(
                        "Available components for " + TOPOLOGY));
        assertTrue(output().contains("component-a"));
        assertTrue(output().contains("component-b"));

        verify(client, times(2)).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class));
    }

    @Test
    void metricsThrowsWhenSelectedStreamIsMissing()
            throws Exception {

        ExecutorStats stats =
                statsWithEmittedMetric("different-stream", 100L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeSingleMetricsPoll(
                        client,
                        2_000L,
                        state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());

        assertEquals(1_000L, getStateLastTime(state));
        assertEquals(0L, getStateLastStatted(state));
    }

    @Test
    void metricsThrowsWhenAllTimeEntryIsMissing()
            throws Exception {

        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Map<String, Long>> emitted = new HashMap<>();
        emitted.put(
                "600",
                Collections.singletonMap(STREAM, 100L));

        when(stats.get_emitted()).thenReturn(emitted);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeSingleMetricsPoll(
                        client,
                        2_000L,
                        state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void metricsThrowsWhenSelectedStatisticsMapIsNull()
            throws Exception {

        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_emitted()).thenReturn(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> invokeSingleMetricsPoll(
                        client,
                        2_000L,
                        state));

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage());
    }

    @Test
    void metricsReturnsZeroThroughputWhenTimeDeltaIsZero()
            throws Throwable {

        ExecutorStats stats =
                statsWithEmittedMetric(STREAM, 2_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 1_000L);

        invokeSingleMetricsPoll(client, 1_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "0\t"
                        + "1000\t"
                        + "0.0";

        assertTrue(output().contains(expectedLine));
    }

    @Test
    void metricsReturnsZeroThroughputWhenMetricDeltaIsZero()
            throws Throwable {

        ExecutorStats stats =
                statsWithEmittedMetric(STREAM, 2_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 2_000L);

        invokeSingleMetricsPoll(client, 2_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "0\t"
                        + "0.0";

        assertTrue(output().contains(expectedLine));
    }

    @Test
    void metricsHandlesNegativeMetricDelta()
            throws Throwable {

        ExecutorStats stats =
                statsWithEmittedMetric(STREAM, 1_000L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(1_000L, 2_000L);

        invokeSingleMetricsPoll(client, 2_000L, state);

        String expectedLine =
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "-1000\t"
                        + "-1.0";

        assertTrue(output().contains(expectedLine));
    }

    /**
     * Nimbus.Iface#getTopologyInfoByNameWithOpts does not declare the general
     * checked type Exception. Mockito therefore rejects thenThrow(new
     * Exception(...)) while configuring the mock.
     * <p>
     * A RuntimeException is valid for every Java method and still verifies
     * that Monitor propagates a Nimbus-side failure without swallowing it.
     */
    @Test
    void metricsPropagatesNimbusException() throws Exception {
        RuntimeException nimbusFailure =
                new RuntimeException("Nimbus unavailable");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenThrow(nimbusFailure);

        Object state = newMetricsState(1_000L, 0L);

        RuntimeException thrown = assertThrows(
                RuntimeException.class,
                () -> invokeSingleMetricsPoll(
                        client,
                        2_000L,
                        state));

        assertSame(nimbusFailure, thrown);
        assertEquals("Nimbus unavailable", thrown.getMessage());
    }

    @Test
    void metricsRequestsTopologyInfoWithoutErrors()
            throws Throwable {

        ExecutorStats stats =
                statsWithEmittedMetric(STREAM, 10L);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats));

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Object state = newMetricsState(0L, 0L);

        invokeSingleMetricsPoll(client, 10L, state);

        ArgumentCaptor<GetInfoOptions> optionsCaptor =
                ArgumentCaptor.forClass(GetInfoOptions.class);

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                optionsCaptor.capture());

        GetInfoOptions options = optionsCaptor.getValue();

        assertNotNull(options);
        assertEquals(
                NumErrorsChoice.NONE,
                options.get_num_err_choice());
    }

    @Test
    void setIntervalStoresProvidedValue() throws Exception {
        monitor.setInterval(25);

        assertEquals(25, getMonitorField("interval"));
    }

    @Test
    void setTopologyStoresProvidedValue() throws Exception {
        monitor.setTopology("new-topology");

        assertEquals(
                "new-topology",
                getMonitorField("topology"));
    }

    @Test
    void setComponentStoresProvidedValue() throws Exception {
        monitor.setComponent("new-component");

        assertEquals(
                "new-component",
                getMonitorField("component"));
    }

    @Test
    void setStreamStoresProvidedValue() throws Exception {
        monitor.setStream("new-stream");

        assertEquals(
                "new-stream",
                getMonitorField("stream"));
    }

    @Test
    void setWatchStoresProvidedValue() throws Exception {
        monitor.setWatch("transferred");

        assertEquals(
                "transferred",
                getMonitorField("watch"));
    }

    @Test
    void settersAcceptNullValuesWithoutImmediateValidation()
            throws Exception {

        monitor.setTopology(null);
        monitor.setComponent(null);
        monitor.setStream(null);
        monitor.setWatch(null);

        assertEquals(null, getMonitorField("topology"));
        assertEquals(null, getMonitorField("component"));
        assertEquals(null, getMonitorField("stream"));
        assertEquals(null, getMonitorField("watch"));
    }

    private ExecutorSummary executor(
            String componentId,
            ExecutorStats statistics) {

        ExecutorSummary executor = mock(ExecutorSummary.class);

        when(executor.get_component_id()).thenReturn(componentId);
        when(executor.get_stats()).thenReturn(statistics);

        return executor;
    }

    private TopologyInfo topologyInfo(
            ExecutorSummary... executors) {

        TopologyInfo topologyInfo = mock(TopologyInfo.class);

        when(topologyInfo.get_executors())
                .thenReturn(List.of(executors));

        return topologyInfo;
    }

    private ExecutorStats statsWithEmittedMetric(
            String streamName,
            long value) {

        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Long> streamValues = new HashMap<>();
        streamValues.put(streamName, value);

        Map<String, Map<String, Long>> emitted = new HashMap<>();
        emitted.put(ALL_TIME, streamValues);

        when(stats.get_emitted()).thenReturn(emitted);

        return stats;
    }

    private ExecutorStats statsWithTransferredMetric() {

        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Long> streamValues = new HashMap<>();
        streamValues.put(MonitorLLMC1GuidedP1Test.STREAM, 2500L);

        Map<String, Map<String, Long>> transferred = new HashMap<>();
        transferred.put(ALL_TIME, streamValues);

        when(stats.get_transferred()).thenReturn(transferred);

        return stats;
    }

    private Object newMetricsState(
            long lastTime,
            long lastStatted) throws Exception {

        Class<?> stateClass =
                Class.forName(
                        "org.apache.storm.utils.Monitor$MetricsState");

        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(
                        long.class,
                        long.class);

        constructor.setAccessible(true);

        return constructor.newInstance(
                lastTime,
                lastStatted);
    }

    private void invokeSingleMetricsPoll(
            Nimbus.Iface nimbusClient,
            long now,
            Object state) throws Throwable {

        Method metricsMethod = null;

        for (Method method : Monitor.class.getDeclaredMethods()) {
            if (method.getName().equals("metrics")
                    && method.getParameterCount() == 3) {
                metricsMethod = method;
                break;
            }
        }

        assertNotNull(
                metricsMethod,
                "The three-argument metrics method was not found");

        metricsMethod.setAccessible(true);

        try {
            metricsMethod.invoke(
                    monitor,
                    nimbusClient,
                    now,
                    state);
        } catch (InvocationTargetException exception) {
            throw exception.getCause();
        }
    }

    private long getStateLastTime(Object state)
            throws Exception {

        Method getter =
                state.getClass().getDeclaredMethod("getLastTime");

        getter.setAccessible(true);

        return (long) getter.invoke(state);
    }

    private long getStateLastStatted(Object state)
            throws Exception {

        Method getter =
                state.getClass().getDeclaredMethod("getLastStatted");

        getter.setAccessible(true);

        return (long) getter.invoke(state);
    }

    private Object getMonitorField(String fieldName)
            throws Exception {

        Field field = Monitor.class.getDeclaredField(fieldName);
        field.setAccessible(true);

        return field.get(monitor);
    }

    private String output() {
        return capturedOutput.toString(StandardCharsets.UTF_8);
    }
}
package org.apache.storm.utils.staticmocking.llm.c4.zero;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.storm.generated.ExecutorStats;
import org.apache.storm.generated.ExecutorSummary;
import org.apache.storm.generated.GetInfoOptions;
import org.apache.storm.generated.Nimbus;
import org.apache.storm.generated.NumErrorsChoice;
import org.apache.storm.generated.TopologyInfo;
import org.apache.storm.thrift.TException;
import org.apache.storm.utils.Monitor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * Comprehensive JUnit 5 tests for {@link Monitor}.
 */
class MonitorLLMC4ZeroShotP2Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String STREAM = "test-stream";

    private final PrintStream originalOut = System.out;
    private final PrintStream originalErr = System.err;

    private ByteArrayOutputStream output;
    private ByteArrayOutputStream errorOutput;

    private Monitor monitor;
    private Nimbus.Iface client;

    @BeforeEach
    void setUp() {
        output = new ByteArrayOutputStream();
        errorOutput = new ByteArrayOutputStream();

        System.setOut(new PrintStream(output));
        System.setErr(new PrintStream(errorOutput));

        monitor = new Monitor();
        client = mock(Nimbus.Iface.class);

        monitor.setInterval(1);
        monitor.setTopology(TOPOLOGY);
        monitor.setComponent(COMPONENT);
        monitor.setStream(STREAM);
        monitor.setWatch("emitted");
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
        System.setErr(originalErr);

        // A test deliberately interrupts the current thread to terminate the
        // otherwise continuous polling loop. Ensure later tests are unaffected.
        Thread.interrupted();
    }

    @Test
    void metricsShouldRejectZeroInterval() {
        monitor.setInterval(0);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals("poll interval must be positive", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNegativeInterval() {
        monitor.setInterval(-1);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals("poll interval must be positive", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullTopology() {
        monitor.setTopology(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals("topology name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyTopology() {
        monitor.setTopology("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals("topology name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsNull()
            throws Exception {

        monitor.setComponent(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor("component-a", null),
                executor("component-b", null),
                executor("component-a", null)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        monitor.metrics(client);

        String printed = standardOutput();

        assertTrue(printed.contains("Available components for "
                + TOPOLOGY + " :"));
        assertTrue(printed.contains("component-a"));
        assertTrue(printed.contains("component-b"));
        assertTrue(printed.contains(
                "Please use -m to specify one component"
        ));
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsEmpty()
            throws Exception {

        monitor.setComponent("");

        TopologyInfo topologyInfo = topologyInfo(
                executor("component-a", null)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        monitor.metrics(client);

        String printed = standardOutput();

        assertTrue(printed.contains("component-a"));
        assertTrue(printed.contains(
                "Please use -m to specify one component"
        ));
    }

    @Test
    void metricsShouldRejectNullStream() {
        monitor.setStream(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals("stream name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectEmptyStream() {
        monitor.setStream("");

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals("stream name must be something", exception.getMessage());
    }

    @Test
    void metricsShouldRejectNullWatch() {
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
    void metricsShouldRejectUnsupportedWatchValue() {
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

    @Test
    void metricsShouldAcceptTransferredWatchDuringConfigurationValidation()
            throws Exception {

        monitor.setWatch("transferred");

        TopologyInfo topologyInfo = topologyInfo(
                executorWithTransferredValue(20L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        // Interrupting before entry lets the method execute one metrics
        // collection and then terminate when Poller invokes Thread.sleep.
        Thread.currentThread().interrupt();

        monitor.metrics(client);

        String printed = standardOutput();

        assertTrue(printed.contains(
                "topology\tcomponent\tparallelism\tstream\ttime-diff ms"
        ));
        assertTrue(printed.contains("\ttransferred\tthroughput (Kt/s)"));
        assertTrue(printed.contains(
                TOPOLOGY + "\t" + COMPONENT + "\t1\t" + STREAM
        ));
        assertTrue(errorOutput().contains("InterruptedException"));
    }

    @Test
    void metricsShouldCollectAndSumEmittedValuesAcrossMatchingExecutors()
            throws Exception {

        ExecutorSummary first =
                executorWithEmittedValue(COMPONENT, 100L);
        ExecutorSummary second =
                executorWithEmittedValue(COMPONENT, 50L);
        ExecutorSummary differentComponent =
                executorWithEmittedValue("other-component", 1000L);

        TopologyInfo topologyInfo = topologyInfo(
                first,
                second,
                differentComponent
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(1000L, 30L);

        monitor.metrics(client, 2000L, state);

        assertEquals(2000L, state.getLastTime());
        assertEquals(150L, state.getLastStatted());

        assertEquals(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "120\t"
                        + "0.12",
                standardOutput().trim()
        );
    }

    @Disabled
    @Test
    void metricsShouldCollectAndSumTransferredValues()
            throws Exception {

        monitor.setWatch("transferred");

        TopologyInfo topologyInfo = topologyInfo(
                executorWithTransferredValue(80L),
                executorWithTransferredValue(20L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(4000L, 40L);

        monitor.metrics(client, 5000L, state);

        assertEquals(5000L, state.getLastTime());
        assertEquals(100L, state.getLastStatted());

        assertEquals(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "60\t"
                        + "0.06",
                standardOutput().trim()
        );
    }

    @Test
    void metricsShouldIgnoreExecutorWithNullStatsWhenAnotherStreamIsFound()
            throws Exception {

        ExecutorSummary nullStatsExecutor = executor(COMPONENT, null);
        ExecutorSummary validExecutor =
                executorWithEmittedValue(COMPONENT, 25L);

        TopologyInfo topologyInfo = topologyInfo(
                nullStatsExecutor,
                validExecutor
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(100L, 5L);

        monitor.metrics(client, 200L, state);

        assertEquals(25L, state.getLastStatted());

        assertEquals(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "100\t"
                        + "20\t"
                        + "0.2",
                standardOutput().trim()
        );
    }

    @Test
    void metricsShouldIgnoreNullWatchedStatsWhenAnotherStreamIsFound()
            throws Exception {

        ExecutorStats nullEmittedStats = mock(ExecutorStats.class);
        when(nullEmittedStats.get_emitted()).thenReturn(null);

        ExecutorSummary missingStatsExecutor =
                executor(COMPONENT, nullEmittedStats);
        ExecutorSummary validExecutor =
                executorWithEmittedValue(COMPONENT, 60L);

        TopologyInfo topologyInfo = topologyInfo(
                missingStatsExecutor,
                validExecutor
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(1000L, 10L);

        monitor.metrics(client, 2000L, state);

        assertEquals(60L, state.getLastStatted());
        assertTrue(standardOutput().contains(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "50\t"
                        + "0.05"
        ));
    }

    @Test
    void metricsShouldIgnoreMissingAllTimeWindowWhenAnotherStreamIsFound()
            throws Exception {

        ExecutorStats missingWindowStats = mock(ExecutorStats.class);
        when(missingWindowStats.get_emitted())
                .thenReturn(Collections.emptyMap());

        ExecutorSummary missingWindowExecutor =
                executor(COMPONENT, missingWindowStats);
        ExecutorSummary validExecutor =
                executorWithEmittedValue(COMPONENT, 40L);

        TopologyInfo topologyInfo = topologyInfo(
                missingWindowExecutor,
                validExecutor
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(0L, 0L);

        monitor.metrics(client, 1000L, state);

        assertEquals(40L, state.getLastStatted());
        assertTrue(standardOutput().contains(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "40\t"
                        + "0.04"
        ));
    }

    @Test
    void metricsShouldThrowWhenRequestedComponentDoesNotExist()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executorWithEmittedValue("component-a", 10L),
                executorWithEmittedValue("component-b", 20L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client, 1000L, state)
        );

        assertEquals(
                "component: " + COMPONENT + " not found",
                exception.getMessage()
        );

        String printed = standardOutput();
        assertTrue(printed.contains("Available components for "
                + TOPOLOGY + " :"));
        assertTrue(printed.contains("component-a"));
        assertTrue(printed.contains("component-b"));

        // Validation occurs before state mutation.
        assertEquals(0L, state.getLastTime());
        assertEquals(0L, state.getLastStatted());
    }

    @Test
    void metricsShouldThrowWhenStatsAreNullForEveryMatchingExecutor()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, null)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(100L, 10L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client, 200L, state)
        );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
        assertEquals(100L, state.getLastTime());
        assertEquals(10L, state.getLastStatted());
    }

    @Test
    void metricsShouldThrowWhenWatchedStatisticsAreNull()
            throws Exception {

        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_emitted()).thenReturn(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(
                        client,
                        200L,
                        new Monitor.MetricsState(100L, 0L)
                )
        );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    void metricsShouldThrowWhenAllTimeWindowIsMissing()
            throws Exception {

        ExecutorStats stats = mock(ExecutorStats.class);
        when(stats.get_emitted())
                .thenReturn(Collections.emptyMap());

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(
                        client,
                        200L,
                        new Monitor.MetricsState(100L, 0L)
                )
        );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    void metricsShouldThrowWhenRequestedStreamIsMissingFromAllTimeWindow()
            throws Exception {

        Map<String, Long> streams = new HashMap<>();
        streams.put("different-stream", 50L);

        ExecutorStats stats = emittedStats(streams);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, stats)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(
                        client,
                        200L,
                        new Monitor.MetricsState(100L, 0L)
                )
        );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    void metricsShouldProduceZeroThroughputWhenStattedDeltaIsZero()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executorWithEmittedValue(COMPONENT, 100L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(1000L, 100L);

        monitor.metrics(client, 2000L, state);

        assertEquals(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "0\t"
                        + "0.0",
                standardOutput().trim()
        );
    }

    @Test
    void metricsShouldProduceZeroThroughputWhenTimeDeltaIsZero()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executorWithEmittedValue(COMPONENT, 200L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(1000L, 100L);

        monitor.metrics(client, 1000L, state);

        assertEquals(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "0\t"
                        + "100\t"
                        + "0.0",
                standardOutput().trim()
        );
    }

    @Test
    void metricsShouldSupportNegativeStattedDelta()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executorWithEmittedValue(COMPONENT, 50L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(1000L, 100L);

        monitor.metrics(client, 2000L, state);

        assertEquals(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "1\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "-50\t"
                        + "-0.05",
                standardOutput().trim()
        );
    }

    @Test
    void metricsShouldIncrementParallelismEvenWhenOneExecutorHasNoStreamValue()
            throws Exception {

        Map<String, Long> missingStreamMap = new HashMap<>();
        missingStreamMap.put("other-stream", 100L);

        ExecutorSummary missingStreamExecutor = executor(
                COMPONENT,
                emittedStats(missingStreamMap)
        );
        ExecutorSummary validExecutor =
                executorWithEmittedValue(COMPONENT, 30L);

        TopologyInfo topologyInfo = topologyInfo(
                missingStreamExecutor,
                validExecutor
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        monitor.metrics(
                client,
                1000L,
                new Monitor.MetricsState(0L, 0L)
        );

        assertTrue(standardOutput().contains(
                TOPOLOGY + "\t"
                        + COMPONENT + "\t"
                        + "2\t"
                        + STREAM + "\t"
                        + "1000\t"
                        + "30\t"
                        + "0.03"
        ));
    }

    @Test
    void metricsShouldRequestTopologyInfoWithNoErrorsOption()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executorWithEmittedValue(COMPONENT, 10L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        monitor.metrics(
                client,
                1000L,
                new Monitor.MetricsState(0L, 0L)
        );

        ArgumentCaptor<GetInfoOptions> optionsCaptor =
                ArgumentCaptor.forClass(GetInfoOptions.class);

        verify(client).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                optionsCaptor.capture()
        );

        assertEquals(
                NumErrorsChoice.NONE,
                optionsCaptor.getValue().get_num_err_choice()
        );
    }

    @Test
    void invalidConfigurationShouldNotContactNimbus() throws TException {
        monitor.setInterval(0);

        assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        verify(client, never()).getTopologyInfoByNameWithOpts(
                any(String.class),
                any(GetInfoOptions.class)
        );
    }

    @Test
    void metricsStateConstructorShouldInitializeBothValues() {
        Monitor.MetricsState state =
                new Monitor.MetricsState(123L, 456L);

        assertEquals(123L, state.getLastTime());
        assertEquals(456L, state.getLastStatted());
    }

    @Test
    void metricsStateSettersShouldUpdateBothValues() {
        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        state.setLastTime(999L);
        state.setLastStatted(888L);

        assertEquals(999L, state.getLastTime());
        assertEquals(888L, state.getLastStatted());
    }

    @Test
    void metricsStateShouldAcceptNegativeValues() {
        Monitor.MetricsState state =
                new Monitor.MetricsState(-10L, -20L);

        assertEquals(-10L, state.getLastTime());
        assertEquals(-20L, state.getLastStatted());

        state.setLastTime(-30L);
        state.setLastStatted(-40L);

        assertEquals(-30L, state.getLastTime());
        assertEquals(-40L, state.getLastStatted());
    }

    @Test
    void successfulMetricsCallShouldNotWriteToStandardError()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executorWithEmittedValue(COMPONENT, 15L)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        monitor.metrics(
                client,
                1000L,
                new Monitor.MetricsState(0L, 0L)
        );

        assertFalse(errorOutput().contains("Exception"));
        assertTrue(errorOutput().isEmpty());
    }

    private TopologyInfo topologyInfo(ExecutorSummary... executors) {
        TopologyInfo topologyInfo = mock(TopologyInfo.class);
        when(topologyInfo.get_executors())
                .thenReturn(Arrays.asList(executors));
        return topologyInfo;
    }

    private ExecutorSummary executor(
            String componentId,
            ExecutorStats stats
    ) {
        ExecutorSummary executor = mock(ExecutorSummary.class);
        when(executor.get_component_id()).thenReturn(componentId);
        when(executor.get_stats()).thenReturn(stats);
        return executor;
    }

    private ExecutorSummary executorWithEmittedValue(
            String componentId,
            long value
    ) {
        Map<String, Long> streams = new HashMap<>();
        streams.put(MonitorLLMC4ZeroShotP2Test.STREAM, value);

        return executor(componentId, emittedStats(streams));
    }

    private ExecutorSummary executorWithTransferredValue(
            long value
    ) {
        Map<String, Long> streams = new HashMap<>();
        streams.put(MonitorLLMC4ZeroShotP2Test.STREAM, value);

        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Map<String, Long>> transferred = new HashMap<>();
        transferred.put(":all-time", streams);

        when(stats.get_transferred()).thenReturn(transferred);

        return executor(MonitorLLMC4ZeroShotP2Test.COMPONENT, stats);
    }

    private ExecutorStats emittedStats(Map<String, Long> streams) {
        ExecutorStats stats = mock(ExecutorStats.class);

        Map<String, Map<String, Long>> emitted = new HashMap<>();
        emitted.put(":all-time", streams);

        when(stats.get_emitted()).thenReturn(emitted);

        return stats;
    }

    private String standardOutput() {
        return output.toString(StandardCharsets.UTF_8);
    }

    private String errorOutput() {
        return errorOutput.toString(StandardCharsets.UTF_8);
    }
}

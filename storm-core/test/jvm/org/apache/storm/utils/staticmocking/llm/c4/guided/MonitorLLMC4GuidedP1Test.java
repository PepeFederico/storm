package org.apache.storm.utils.staticmocking.llm.c4.guided;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;

class MonitorLLMC4GuidedP1Test {

    private static final String TOPOLOGY = "test-topology";
    private static final String COMPONENT = "test-component";
    private static final String OTHER_COMPONENT = "other-component";
    private static final String STREAM = "default";
    private static final String ALL_TIME_WINDOW = ":all-time";

    private final PrintStream originalOut = System.out;
    private final PrintStream originalErr = System.err;

    private ByteArrayOutputStream standardOutput;
    private ByteArrayOutputStream standardError;
    private Monitor monitor;
    private Nimbus.Iface client;

    @BeforeEach
    void setUp() {
        standardOutput = new ByteArrayOutputStream();
        standardError = new ByteArrayOutputStream();

        System.setOut(new PrintStream(standardOutput, true));
        System.setErr(new PrintStream(standardError, true));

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

        /*
         * Evita che un test lasci il thread worker di JUnit nello stato
         * interrupted, influenzando i test eseguiti successivamente.
         */
        Thread.interrupted();
    }

    @Test
    void metricsWithStateShouldCollectEmittedMetricsAndUpdateState()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 1_500L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(
                1_000L,
                500L
        );

        monitor.metrics(client, 2_000L, state);

        String output = output();

        assertAll(
                () -> assertEquals(2_000L, state.getLastTime()),
                () -> assertEquals(1_500L, state.getLastStatted()),
                () -> assertTrue(
                        output.contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t1\t"
                                        + STREAM + "\t1000\t1000\t1.0"
                        )
                )
        );
    }

    @Test
    void metricsWithStateShouldCollectTransferredMetrics()
            throws Exception {

        monitor.setWatch("transferred");

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithTransferredValue(STREAM, 2_000L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(
                1_000L,
                1_000L
        );

        monitor.metrics(client, 3_000L, state);

        String output = output();

        assertAll(
                () -> assertEquals(3_000L, state.getLastTime()),
                () -> assertEquals(2_000L, state.getLastStatted()),
                () -> assertTrue(
                        output.contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t1\t"
                                        + STREAM + "\t2000\t1000\t0.5"
                        )
                )
        );
    }

    @Test
    void metricsWithStateShouldAggregateValuesFromMultipleExecutors()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 1_000L)
                ),
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 2_000L)
                ),
                executor(
                        OTHER_COMPONENT,
                        statsWithEmittedValue(STREAM, 100_000L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        monitor.metrics(client, 1_000L, state);

        String output = output();

        assertAll(
                () -> assertEquals(1_000L, state.getLastTime()),
                () -> assertEquals(3_000L, state.getLastStatted()),
                () -> assertTrue(
                        output.contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t2\t"
                                        + STREAM + "\t1000\t3000\t3.0"
                        )
                ),
                () -> assertFalse(output.contains("100000"))
        );
    }

    @Test
    void metricsWithStateShouldProduceZeroThroughputWhenStattedDeltaIsZero()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 500L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(
                1_000L,
                500L
        );

        monitor.metrics(client, 2_000L, state);

        assertTrue(
                output().contains(
                        TOPOLOGY + "\t"
                                + COMPONENT + "\t1\t"
                                + STREAM + "\t1000\t0\t0.0"
                )
        );
    }

    @Test
    void metricsWithStateShouldProduceZeroThroughputWhenTimeDeltaIsZero()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 1_000L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(
                2_000L,
                500L
        );

        monitor.metrics(client, 2_000L, state);

        assertTrue(
                output().contains(
                        TOPOLOGY + "\t"
                                + COMPONENT + "\t1\t"
                                + STREAM + "\t0\t500\t0.0"
                )
        );
    }

    @Test
    void metricsWithStateShouldSupportNegativeDeltas()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 500L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state = new Monitor.MetricsState(
                1_000L,
                1_500L
        );

        monitor.metrics(client, 2_000L, state);

        assertAll(
                () -> assertEquals(500L, state.getLastStatted()),
                () -> assertTrue(
                        output().contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t1\t"
                                        + STREAM + "\t1000\t-1000\t-1.0"
                        )
                )
        );
    }

    @Test
    void metricsWithStateShouldIgnoreMatchingExecutorWithNullStats()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, null),
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 900L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        monitor.metrics(client, 300L, state);

        assertAll(
                () -> assertEquals(900L, state.getLastStatted()),
                () -> assertTrue(
                        output().contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t2\t"
                                        + STREAM + "\t300\t900\t3.0"
                        )
                )
        );
    }

    @Test
    void metricsWithStateShouldIgnoreNullWatchedStatisticsMap()
            throws Exception {

        ExecutorStats firstStats = new ExecutorStats();
        firstStats.set_emitted(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, firstStats),
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 200L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        monitor.metrics(client, 100L, state);

        assertAll(
                () -> assertEquals(200L, state.getLastStatted()),
                () -> assertTrue(
                        output().contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t2\t"
                                        + STREAM + "\t100\t200\t2.0"
                        )
                )
        );
    }

    @Test
    void metricsWithStateShouldIgnoreStatisticsWithoutAllTimeWindow()
            throws Exception {

        ExecutorStats firstStats = new ExecutorStats();

        Map<String, Map<String, Long>> emitted = new HashMap<>();
        emitted.put(
                "600",
                Collections.singletonMap(STREAM, 800L)
        );

        firstStats.set_emitted(emitted);

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, firstStats),
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 400L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        monitor.metrics(client, 200L, state);

        assertAll(
                () -> assertEquals(400L, state.getLastStatted()),
                () -> assertTrue(
                        output().contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t2\t"
                                        + STREAM + "\t200\t400\t2.0"
                        )
                )
        );
    }

    @Test
    void metricsWithStateShouldThrowWhenComponentDoesNotExist()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        "component-one",
                        statsWithEmittedValue(STREAM, 1L)
                ),
                executor(
                        "component-two",
                        statsWithEmittedValue(STREAM, 2L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(10L, 20L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client, 100L, state)
        );

        String output = output();

        assertAll(
                () -> assertEquals(
                        "component: " + COMPONENT + " not found",
                        exception.getMessage()
                ),
                () -> assertEquals(10L, state.getLastTime()),
                () -> assertEquals(20L, state.getLastStatted()),
                () -> assertTrue(
                        output.contains(
                                "Available components for "
                                        + TOPOLOGY
                                        + " :"
                        )
                ),
                () -> assertTrue(output.contains("component-one")),
                () -> assertTrue(output.contains("component-two"))
        );

        /*
         * Una chiamata viene effettuata da metrics().
         * La seconda viene effettuata da printAvailableComponents().
         */
        verify(
                client,
                times(2)
        ).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        );
    }

    @Test
    void metricsWithStateShouldThrowWhenConfiguredStreamDoesNotExist()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(
                                "different-stream",
                                50L
                        )
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(10L, 20L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client, 100L, state)
        );

        assertAll(
                () -> assertEquals(
                        "stream: " + STREAM + " not found",
                        exception.getMessage()
                ),
                () -> assertEquals(10L, state.getLastTime()),
                () -> assertEquals(20L, state.getLastStatted())
        );
    }

    @Test
    void metricsWithStateShouldThrowWhenAllMatchingExecutorsHaveNullStats()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(COMPONENT, null)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client, 100L, state)
        );

        assertEquals(
                "stream: " + STREAM + " not found",
                exception.getMessage()
        );
    }

    @Test
    void metricsWithStateShouldPropagateNimbusException()
            throws Exception {

        /*
         * RuntimeException è intenzionalmente usata al posto di Exception.
         *
         * Mockito non consente di configurare una checked exception generica
         * quando il metodo mockato non la dichiara nella propria firma.
         */
        RuntimeException nimbusFailure =
                new RuntimeException("Nimbus is unavailable");

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenThrow(nimbusFailure);

        Monitor.MetricsState state =
                new Monitor.MetricsState(10L, 20L);

        RuntimeException actual = assertThrows(
                RuntimeException.class,
                () -> monitor.metrics(client, 100L, state)
        );

        assertAll(
                () -> assertSame(nimbusFailure, actual),
                () -> assertEquals(
                        "Nimbus is unavailable",
                        actual.getMessage()
                ),
                () -> assertEquals(10L, state.getLastTime()),
                () -> assertEquals(20L, state.getLastStatted())
        );
    }

    @Test
    void metricsWithStateShouldRequestTopologyInfoWithoutErrors()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 10L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        monitor.metrics(
                client,
                100L,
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
    void metricsShouldRejectZeroIntervalBeforeCallingNimbus()
            throws Exception {

        monitor.setInterval(0);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "poll interval must be positive",
                exception.getMessage()
        );

        verify(
                client,
                never()
        ).getTopologyInfoByNameWithOpts(
                any(String.class),
                any(GetInfoOptions.class)
        );
    }

    @Test
    void metricsShouldRejectNegativeIntervalBeforeCallingNimbus()
            throws Exception {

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
    void metricsShouldRejectNullTopology()
            throws Exception {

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
    void metricsShouldRejectEmptyTopology()
            throws Exception {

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
    void metricsShouldPrintAvailableComponentsWhenComponentIsNull()
            throws Exception {

        monitor.setComponent(null);

        TopologyInfo topologyInfo = topologyInfo(
                executor("bolt-one", null),
                executor("bolt-two", null),
                executor("bolt-one", null)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        assertDoesNotThrow(() -> monitor.metrics(client));

        String output = output();

        assertAll(
                () -> assertTrue(
                        output.contains(
                                "Available components for "
                                        + TOPOLOGY
                                        + " :"
                        )
                ),
                () -> assertTrue(output.contains("bolt-one")),
                () -> assertTrue(output.contains("bolt-two")),
                () -> assertEquals(
                        1,
                        occurrences(output, "bolt-one")
                ),
                () -> assertTrue(
                        output.contains(
                                "Please use -m to specify one component"
                        )
                ),
                () -> assertFalse(
                        output.contains(
                                "topology\tcomponent\tparallelism"
                        )
                )
        );
    }

    @Test
    void metricsShouldPrintAvailableComponentsWhenComponentIsEmpty()
            throws Exception {

        monitor.setComponent("");

        TopologyInfo topologyInfo = topologyInfo(
                executor("bolt", null)
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        assertDoesNotThrow(() -> monitor.metrics(client));

        assertAll(
                () -> assertTrue(output().contains("bolt")),
                () -> assertTrue(
                        output().contains(
                                "Please use -m to specify one component"
                        )
                )
        );
    }

    @Test
    void metricsShouldRejectNullStream()
            throws Exception {

        monitor.setStream(null);

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> monitor.metrics(client)
        );

        assertEquals(
                "stream name must be something",
                exception.getMessage()
        );

        verify(
                client,
                never()
        ).getTopologyInfoByNameWithOpts(
                any(String.class),
                any(GetInfoOptions.class)
        );
    }

    @Test
    void metricsShouldRejectEmptyStream()
            throws Exception {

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
    void metricsShouldRejectNullWatch()
            throws Exception {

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
    void metricsShouldRejectUnsupportedWatchValue()
            throws Exception {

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
    @Timeout(5)
    void metricsShouldPrintHeaderProcessOneIterationAndStopWhenInterrupted()
            throws Exception {

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        COMPONENT,
                        statsWithEmittedValue(STREAM, 100L)
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        /*
         * metrics(client) normalmente esegue un ciclo infinito.
         *
         * Pre-interrompendo il thread corrente, la prima raccolta delle
         * metriche viene completata. Successivamente Poller.nextPoll()
         * invoca Thread.sleep(), che lancia InterruptedException e permette
         * al metodo di uscire dal ciclo.
         */
        Thread.currentThread().interrupt();

        assertDoesNotThrow(() -> monitor.metrics(client));

        String output = output();
        String error = errorOutput();

        assertAll(
                () -> assertTrue(
                        output.contains(
                                "topology\tcomponent\tparallelism\tstream\t"
                                        + "time-diff ms\temitted\t"
                                        + "throughput (Kt/s)"
                        )
                ),
                () -> assertTrue(
                        output.contains(
                                TOPOLOGY + "\t"
                                        + COMPONENT + "\t1\t"
                                        + STREAM + "\t0\t100\t0.0"
                        )
                ),
                () -> assertTrue(
                        error.contains("InterruptedException")
                ),
                () -> assertFalse(
                        Thread.currentThread().isInterrupted()
                )
        );

        verify(
                client,
                times(1)
        ).getTopologyInfoByNameWithOpts(
                eq(TOPOLOGY),
                any(GetInfoOptions.class)
        );
    }

    @Test
    void metricsStateConstructorShouldInitializeBothValues() {
        Monitor.MetricsState state =
                new Monitor.MetricsState(123L, 456L);

        assertAll(
                () -> assertEquals(123L, state.getLastTime()),
                () -> assertEquals(456L, state.getLastStatted())
        );
    }

    @Test
    void metricsStateSetLastTimeShouldUpdateLastTime() {
        Monitor.MetricsState state =
                new Monitor.MetricsState(1L, 2L);

        state.setLastTime(Long.MAX_VALUE);

        assertAll(
                () -> assertEquals(
                        Long.MAX_VALUE,
                        state.getLastTime()
                ),
                () -> assertEquals(
                        2L,
                        state.getLastStatted()
                )
        );
    }

    @Test
    void metricsStateSetLastStattedShouldUpdateLastStatted() {
        Monitor.MetricsState state =
                new Monitor.MetricsState(1L, 2L);

        state.setLastStatted(Long.MIN_VALUE);

        assertAll(
                () -> assertEquals(
                        Long.MIN_VALUE,
                        state.getLastStatted()
                ),
                () -> assertEquals(
                        1L,
                        state.getLastTime()
                )
        );
    }

    @Test
    void setterMethodsShouldConfigureMonitorForMetricsCollection()
            throws Exception {

        Monitor configuredMonitor = new Monitor();

        configuredMonitor.setInterval(1);
        configuredMonitor.setTopology("configured-topology");
        configuredMonitor.setComponent("configured-component");
        configuredMonitor.setStream("configured-stream");
        configuredMonitor.setWatch("transferred");

        TopologyInfo topologyInfo = topologyInfo(
                executor(
                        "configured-component",
                        statsWithTransferredValue(
                                "configured-stream",
                                750L
                        )
                )
        );

        when(client.getTopologyInfoByNameWithOpts(
                eq("configured-topology"),
                any(GetInfoOptions.class)
        )).thenReturn(topologyInfo);

        Monitor.MetricsState state =
                new Monitor.MetricsState(0L, 0L);

        configuredMonitor.metrics(client, 250L, state);

        assertAll(
                () -> assertEquals(250L, state.getLastTime()),
                () -> assertEquals(750L, state.getLastStatted()),
                () -> assertTrue(
                        output().contains(
                                "configured-topology\t"
                                        + "configured-component\t1\t"
                                        + "configured-stream\t"
                                        + "250\t750\t3.0"
                        )
                )
        );
    }

    private TopologyInfo topologyInfo(
            ExecutorSummary... executors
    ) {

        TopologyInfo topologyInfo = new TopologyInfo();

        List<ExecutorSummary> executorList = new ArrayList<>();
        Collections.addAll(executorList, executors);

        topologyInfo.set_executors(executorList);

        return topologyInfo;
    }

    private ExecutorSummary executor(
            String componentId,
            ExecutorStats stats
    ) {

        ExecutorSummary executor = new ExecutorSummary();
        executor.set_component_id(componentId);

        if (stats != null) {
            executor.set_stats(stats);
        }

        return executor;
    }

    private ExecutorStats statsWithEmittedValue(
            String streamName,
            long value
    ) {

        ExecutorStats stats = new ExecutorStats();
        stats.set_emitted(
                watchedStatistics(streamName, value)
        );

        return stats;
    }

    private ExecutorStats statsWithTransferredValue(
            String streamName,
            long value
    ) {

        ExecutorStats stats = new ExecutorStats();
        stats.set_transferred(
                watchedStatistics(streamName, value)
        );

        return stats;
    }

    private Map<String, Map<String, Long>> watchedStatistics(
            String streamName,
            long value
    ) {

        Map<String, Long> streamStatistics = new HashMap<>();
        streamStatistics.put(streamName, value);

        Map<String, Map<String, Long>> watchedStatistics =
                new HashMap<>();

        watchedStatistics.put(
                ALL_TIME_WINDOW,
                streamStatistics
        );

        return watchedStatistics;
    }

    private String output() {
        return new String(
                standardOutput.toByteArray(),
                StandardCharsets.UTF_8
        );
    }

    private String errorOutput() {
        return new String(
                standardError.toByteArray(),
                StandardCharsets.UTF_8
        );
    }

    private int occurrences(
            String text,
            String expected
    ) {

        int count = 0;
        int index = 0;

        while ((index = text.indexOf(expected, index)) >= 0) {
            count++;
            index += expected.length();
        }

        return count;
    }
}
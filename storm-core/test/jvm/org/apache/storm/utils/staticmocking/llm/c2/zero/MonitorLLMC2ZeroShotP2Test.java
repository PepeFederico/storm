package org.apache.storm.utils.staticmocking.llm.c2.zero;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import org.apache.storm.generated.ExecutorStats;
import org.apache.storm.generated.ExecutorSummary;
import org.apache.storm.generated.GetInfoOptions;
import org.apache.storm.generated.Nimbus;
import org.apache.storm.generated.TopologyInfo;
import org.apache.storm.utils.Monitor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MonitorLLMC2ZeroShotP2Test {

    private PrintStream originalOut;
    private ByteArrayOutputStream outputStream;

    @BeforeEach
    void setUp() {
        originalOut = System.out;
        outputStream = new ByteArrayOutputStream();
        System.setOut(new PrintStream(outputStream));
    }

    @AfterEach
    void tearDown() {
        System.setOut(originalOut);
    }

    private void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = Monitor.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    private Object invokePrivate(Object target, String methodName,
                                 Class<?>[] parameterTypes,
                                 Object... args) throws Exception {
        Method method = Monitor.class.getDeclaredMethod(methodName, parameterTypes);
        method.setAccessible(true);
        return method.invoke(target, args);
    }

    private ExecutorSummary createExecutor(String componentId, Long streamValue) {
        ExecutorSummary executor = mock(ExecutorSummary.class);
        when(executor.get_component_id()).thenReturn(componentId);

        ExecutorStats stats = mock(ExecutorStats.class);

        if (streamValue != null) {
            Map<String, Long> allTimeValues = new HashMap<>();
            allTimeValues.put("stream-1", streamValue);

            Map<String, Map<String, Long>> transferred = new HashMap<>();
            transferred.put(":all-time", allTimeValues);

            when(stats.get_transferred()).thenReturn(transferred);
            when(stats.get_emitted()).thenReturn(transferred);
        }

        when(executor.get_stats()).thenReturn(stats);
        return executor;
    }

    private TopologyInfo createTopologyInfo(ExecutorSummary... executors) {
        TopologyInfo topologyInfo = mock(TopologyInfo.class);
        when(topologyInfo.get_executors()).thenReturn(Arrays.asList(executors));
        return topologyInfo;
    }

    @Test
    void testSetters() throws Exception {
        Monitor monitor = new Monitor();

        monitor.setInterval(9);
        monitor.setTopology("topologyA");
        monitor.setComponent("componentA");
        monitor.setStream("streamA");
        monitor.setWatch("transferred");

        Field interval = Monitor.class.getDeclaredField("interval");
        interval.setAccessible(true);

        Field topology = Monitor.class.getDeclaredField("topology");
        topology.setAccessible(true);

        Field component = Monitor.class.getDeclaredField("component");
        component.setAccessible(true);

        Field stream = Monitor.class.getDeclaredField("stream");
        stream.setAccessible(true);

        Field watch = Monitor.class.getDeclaredField("watch");
        watch.setAccessible(true);

        assertEquals(9, interval.get(monitor));
        assertEquals("topologyA", topology.get(monitor));
        assertEquals("componentA", component.get(monitor));
        assertEquals("streamA", stream.get(monitor));
        assertEquals("transferred", watch.get(monitor));
    }

    @Test
    void testValidateConfigurationInvalidInterval() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "interval", 0);
        setField(monitor, "topology", "topology");

        Method method = Monitor.class.getDeclaredMethod("validateConfiguration");
        method.setAccessible(true);

        InvocationTargetException ex =
                assertThrows(InvocationTargetException.class, () -> method.invoke(monitor));

        assertInstanceOf(IllegalArgumentException.class, ex.getCause());
        assertEquals("poll interval must be positive",
                ex.getCause().getMessage());
    }

    @Test
    void testValidateConfigurationMissingTopology() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "interval", 1);
        setField(monitor, "topology", "");

        Method method = Monitor.class.getDeclaredMethod("validateConfiguration");
        method.setAccessible(true);

        InvocationTargetException ex =
                assertThrows(InvocationTargetException.class, () -> method.invoke(monitor));

        assertEquals("topology name must be something",
                ex.getCause().getMessage());
    }

    @Test
    void testValidateConfigurationDiscoveryModeReturnsSuccessfully() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "interval", 1);
        setField(monitor, "topology", "topology");
        setField(monitor, "component", "");

        Method method = Monitor.class.getDeclaredMethod("validateConfiguration");
        method.setAccessible(true);

        assertDoesNotThrow(() -> method.invoke(monitor));
    }

    @Test
    void testValidateConfigurationMissingStream() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "interval", 1);
        setField(monitor, "topology", "topology");
        setField(monitor, "component", "component");
        setField(monitor, "stream", "");

        Method method = Monitor.class.getDeclaredMethod("validateConfiguration");
        method.setAccessible(true);

        InvocationTargetException ex =
                assertThrows(InvocationTargetException.class, () -> method.invoke(monitor));

        assertEquals("stream name must be something",
                ex.getCause().getMessage());
    }

    @Test
    void testValidateConfigurationInvalidWatch() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "interval", 1);
        setField(monitor, "topology", "topology");
        setField(monitor, "component", "component");
        setField(monitor, "stream", "stream");
        setField(monitor, "watch", "invalid");

        Method method = Monitor.class.getDeclaredMethod("validateConfiguration");
        method.setAccessible(true);

        InvocationTargetException ex =
                assertThrows(InvocationTargetException.class, () -> method.invoke(monitor));

        assertEquals(
                "watch item must either be transferred or emitted",
                ex.getCause().getMessage()
        );
    }

    @Test
    void testValidateConfigurationValidTransferred() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "interval", 1);
        setField(monitor, "topology", "topology");
        setField(monitor, "component", "component");
        setField(monitor, "stream", "stream");
        setField(monitor, "watch", "transferred");

        Method method = Monitor.class.getDeclaredMethod("validateConfiguration");
        method.setAccessible(true);

        assertDoesNotThrow(() -> method.invoke(monitor));
    }

    @Test
    void testGetTopologyInfoUsesExpectedOptions() throws Exception {
        Monitor monitor = new Monitor();

        Nimbus.Iface client = mock(Nimbus.Iface.class);
        TopologyInfo info = mock(TopologyInfo.class);

        when(client.getTopologyInfoByNameWithOpts(eq("topologyA"), any(GetInfoOptions.class)))
                .thenReturn(info);

        TopologyInfo result = (TopologyInfo) invokePrivate(
                monitor,
                "getTopologyInfo",
                new Class<?>[]{Nimbus.Iface.class, String.class},
                client,
                "topologyA"
        );

        assertSame(info, result);

        verify(client).getTopologyInfoByNameWithOpts(eq("topologyA"), any(GetInfoOptions.class));
    }

    @Test
    void testGetComponentsReturnsUniqueComponents() throws Exception {
        Monitor monitor = new Monitor();

        ExecutorSummary ex1 = mock(ExecutorSummary.class);
        ExecutorSummary ex2 = mock(ExecutorSummary.class);
        ExecutorSummary ex3 = mock(ExecutorSummary.class);

        when(ex1.get_component_id()).thenReturn("spout");
        when(ex2.get_component_id()).thenReturn("bolt");
        when(ex3.get_component_id()).thenReturn("spout");

        TopologyInfo topologyInfo = createTopologyInfo(ex1, ex2, ex3);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(anyString(), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        @SuppressWarnings("unchecked")
        java.util.HashSet<String> result =
                (java.util.HashSet<String>) invokePrivate(
                        monitor,
                        "getComponents",
                        new Class<?>[]{Nimbus.Iface.class, String.class},
                        client,
                        "topology"
                );

        assertEquals(2, result.size());
        assertTrue(result.contains("spout"));
        assertTrue(result.contains("bolt"));
    }

    @Test
    void testCalculateThroughputNormalCase() throws Exception {
        Monitor monitor = new Monitor();

        double result = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                100L,
                20L
        );

        assertEquals(5.0d, result);
    }

    @Test
    void testCalculateThroughputZeroDelta() throws Exception {
        Monitor monitor = new Monitor();

        double result1 = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                0L,
                10L
        );

        double result2 = (double) invokePrivate(
                monitor,
                "calculateThroughput",
                new Class<?>[]{long.class, long.class},
                10L,
                0L
        );

        assertEquals(0.0d, result1);
        assertEquals(0.0d, result2);
    }

    @Test
    void testMetricsCollectAndPrintTransferredStatistics() throws Exception {
        Monitor monitor = new Monitor();

        monitor.setTopology("topology");
        monitor.setComponent("componentA");
        monitor.setStream("stream-1");
        monitor.setWatch("transferred");

        ExecutorSummary executor1 = createExecutor("componentA", 100L);
        ExecutorSummary executor2 = createExecutor("componentA", 50L);

        TopologyInfo topologyInfo = createTopologyInfo(executor1, executor2);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(anyString(), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Class<?> stateClass = Class.forName("org.apache.storm.utils.Monitor$MetricsState");
        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        Object state = constructor.newInstance(1000L, 100L);

        Method metricsMethod = Monitor.class.getMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                stateClass
        );

        metricsMethod.invoke(monitor, client, 2000L, state);

        String output = outputStream.toString();

        assertTrue(output.contains("topology"));
        assertTrue(output.contains("componentA"));
        assertTrue(output.contains("stream-1"));
        assertTrue(output.contains("2"));
        assertTrue(output.contains("50"));
    }

    @Test
    void testMetricsUsesEmittedStatistics() throws Exception {
        Monitor monitor = new Monitor();

        monitor.setTopology("topology");
        monitor.setComponent("componentA");
        monitor.setStream("stream-1");
        monitor.setWatch("emitted");

        ExecutorSummary executor = createExecutor("componentA", 200L);

        TopologyInfo topologyInfo = createTopologyInfo(executor);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(anyString(), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Class<?> stateClass = Class.forName("org.apache.storm.utils.Monitor$MetricsState");
        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        Object state = constructor.newInstance(1000L, 0L);

        Method metricsMethod = Monitor.class.getMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                stateClass
        );

        metricsMethod.invoke(monitor, client, 2000L, state);

        assertTrue(outputStream.toString().contains("200"));
    }

    @Test
    void testMetricsComponentNotFound() throws Exception {
        Monitor monitor = new Monitor();

        monitor.setTopology("topology");
        monitor.setComponent("missing");
        monitor.setStream("stream-1");
        monitor.setWatch("transferred");

        ExecutorSummary executor = createExecutor("otherComponent", 100L);

        TopologyInfo topologyInfo = createTopologyInfo(executor);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(anyString(), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Class<?> stateClass = Class.forName("org.apache.storm.utils.Monitor$MetricsState");
        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        Object state = constructor.newInstance(0L, 0L);

        Method metricsMethod = Monitor.class.getMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                stateClass
        );

        InvocationTargetException ex =
                assertThrows(
                        InvocationTargetException.class,
                        () -> metricsMethod.invoke(monitor, client, 10L, state)
                );

        assertInstanceOf(IllegalArgumentException.class, ex.getCause());
        assertTrue(
                ex.getCause().getMessage().contains(
                        "component: missing not found"
                )
        );
    }

    @Test
    void testMetricsStreamNotFound() throws Exception {
        Monitor monitor = new Monitor();

        monitor.setTopology("topology");
        monitor.setComponent("componentA");
        monitor.setStream("missing-stream");
        monitor.setWatch("transferred");

        ExecutorSummary executor = createExecutor("componentA", null);

        TopologyInfo topologyInfo = createTopologyInfo(executor);

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(anyString(), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        Class<?> stateClass = Class.forName("org.apache.storm.utils.Monitor$MetricsState");
        Constructor<?> constructor =
                stateClass.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        Object state = constructor.newInstance(0L, 0L);

        Method metricsMethod = Monitor.class.getMethod(
                "metrics",
                Nimbus.Iface.class,
                long.class,
                stateClass
        );

        InvocationTargetException ex =
                assertThrows(
                        InvocationTargetException.class,
                        () -> metricsMethod.invoke(monitor, client, 10L, state)
                );

        assertInstanceOf(IllegalArgumentException.class, ex.getCause());
        assertTrue(
                ex.getCause().getMessage().contains(
                        "stream: missing-stream not found"
                )
        );
    }

    //  Modificato tramite ciclo di riparazione col LLM
    @Test
    void testPrintAvailableComponentsOutputsComponents() throws Exception {
        Monitor monitor = new Monitor();

        setField(monitor, "topology", "topology");

        ExecutorSummary ex1 = mock(ExecutorSummary.class);
        ExecutorSummary ex2 = mock(ExecutorSummary.class);

        when(ex1.get_component_id()).thenReturn("comp1");
        when(ex2.get_component_id()).thenReturn("comp2");

        TopologyInfo topologyInfo = mock(TopologyInfo.class);
        when(topologyInfo.get_executors()).thenReturn(Arrays.asList(ex1, ex2));

        Nimbus.Iface client = mock(Nimbus.Iface.class);

        when(client.getTopologyInfoByNameWithOpts(anyString(), any(GetInfoOptions.class)))
                .thenReturn(topologyInfo);

        invokePrivate(
                monitor,
                "printAvailableComponents",
                new Class<?>[]{Nimbus.Iface.class},
                client
        );

        String output = outputStream.toString();

        assertTrue(output.contains("Available components for topology"));
        assertTrue(output.contains("comp1"));
        assertTrue(output.contains("comp2"));
    }

    @Test
    void testMetricsStateAccessors() throws Exception {
        Class<?> clazz =
                Class.forName("org.apache.storm.utils.Monitor$MetricsState");

        Constructor<?> constructor =
                clazz.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        Object state = constructor.newInstance(10L, 20L);

        Method getLastTime = clazz.getDeclaredMethod("getLastTime");
        Method setLastTime = clazz.getDeclaredMethod("setLastTime", long.class);
        Method getLastStatted = clazz.getDeclaredMethod("getLastStatted");
        Method setLastStatted =
                clazz.getDeclaredMethod("setLastStatted", long.class);

        getLastTime.setAccessible(true);
        setLastTime.setAccessible(true);
        getLastStatted.setAccessible(true);
        setLastStatted.setAccessible(true);

        assertEquals(10L, getLastTime.invoke(state));
        assertEquals(20L, getLastStatted.invoke(state));

        setLastTime.invoke(state, 30L);
        setLastStatted.invoke(state, 40L);

        assertEquals(30L, getLastTime.invoke(state));
        assertEquals(40L, getLastStatted.invoke(state));
    }

    @Test
    void testPollerGettersAndSetters() throws Exception {
        Class<?> clazz =
                Class.forName("org.apache.storm.utils.Monitor$Poller");

        Constructor<?> constructor =
                clazz.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        Object poller = constructor.newInstance(100L, 200L);

        Method getStartTime = clazz.getDeclaredMethod("getStartTime");
        Method setStartTime = clazz.getDeclaredMethod("setStartTime", long.class);
        Method getPollMs = clazz.getDeclaredMethod("getPollMs");
        Method setPollMs = clazz.getDeclaredMethod("setPollMs", long.class);

        getStartTime.setAccessible(true);
        setStartTime.setAccessible(true);
        getPollMs.setAccessible(true);
        setPollMs.setAccessible(true);

        assertEquals(100L, getStartTime.invoke(poller));
        assertEquals(200L, getPollMs.invoke(poller));

        setStartTime.invoke(poller, 300L);
        setPollMs.invoke(poller, 400L);

        assertEquals(300L, getStartTime.invoke(poller));
        assertEquals(400L, getPollMs.invoke(poller));
    }

    @Test
    void testPollerNextPollReturnsTimestamp() throws Exception {
        Class<?> clazz =
                Class.forName("org.apache.storm.utils.Monitor$Poller");

        Constructor<?> constructor =
                clazz.getDeclaredConstructor(long.class, long.class);
        constructor.setAccessible(true);

        long now = System.currentTimeMillis();

        Object poller = constructor.newInstance(now - 1000L, 1L);

        Method nextPoll = clazz.getDeclaredMethod("nextPoll");
        nextPoll.setAccessible(true);

        long result = (Long) nextPoll.invoke(poller);

        assertTrue(result > 0L);
    }
}

package org.apache.storm.scheduler.evenscheduler.llm.c3.zeroshot;

import org.apache.storm.metric.StormMetricsRegistry;
import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class EvenSchedulerC3LLMZeroShotP2Test {

    private EvenScheduler scheduler;
    private Cluster cluster;
    private Topologies topologies;

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
    }

    private void verifyAssignmentIgnoringOrder(
            WorkerSlot expectedSlot,
            String topologyId,
            ExecutorDetails... expectedExecutors) {

        verify(cluster).assign(
                eq(expectedSlot),
                eq(topologyId),
                argThat(actualExecutors ->
                        actualExecutors != null
                                && actualExecutors.size() == expectedExecutors.length
                                && new HashSet<>(actualExecutors).equals(
                                new HashSet<>(Arrays.asList(expectedExecutors)))
                )
        );
    }

    private WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private ExecutorDetails executor(int start, int end) {
        return new ExecutorDetails(start, end);
    }

    private TopologyDetails mockTopology(
            String id,
            String name,
            int workers,
            Set<ExecutorDetails> executors) {

        TopologyDetails topology = mock(TopologyDetails.class);

        when(topology.getId()).thenReturn(id);
        when(topology.getNumWorkers()).thenReturn(workers);
        when(topology.getExecutors()).thenReturn(executors);

        return topology;
    }

    private void configureScheduling(
            TopologyDetails topology,
            List<WorkerSlot> availableSlots) {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));

        when(cluster.getAvailableSlots()).thenReturn(availableSlots);

        when(cluster.getAssignmentById(topology.getId()))
                .thenReturn(null);
    }

    private void assertAssignedExactly(
            String topologyId,
            Set<ExecutorDetails> expectedExecutors,
            int expectedSlots) {

        @SuppressWarnings("unchecked")
        org.mockito.ArgumentCaptor<List<ExecutorDetails>> executorsCaptor =
                org.mockito.ArgumentCaptor.forClass(List.class);

        org.mockito.ArgumentCaptor<WorkerSlot> slotCaptor =
                org.mockito.ArgumentCaptor.forClass(WorkerSlot.class);

        verify(cluster, times(expectedSlots)).assign(
                slotCaptor.capture(),
                eq(topologyId),
                executorsCaptor.capture());

        Set<ExecutorDetails> actualExecutors = new HashSet<>();
        Set<WorkerSlot> actualSlots = new HashSet<>();

        for (int i = 0; i < expectedSlots; i++) {
            WorkerSlot assignedSlot = slotCaptor.getAllValues().get(i);
            List<ExecutorDetails> assignedExecutors =
                    executorsCaptor.getAllValues().get(i);

            assertTrue(actualSlots.add(assignedSlot),
                    "Each worker slot should be assigned only once");

            for (ExecutorDetails executor : assignedExecutors) {
                assertTrue(actualExecutors.add(executor),
                        "An executor must not be assigned more than once");
            }
        }

        assertEquals(expectedExecutors, actualExecutors);
    }

    @Test
    @DisplayName("sortSlots returns null for null input")
    void testSortSlotsNullInput() {
        assertNull(EvenScheduler.sortSlots(null));
    }

    @Test
    @DisplayName("sortSlots returns null for empty input")
    void testSortSlotsEmptyInput() {
        assertNull(EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    @DisplayName("sortSlots preserves a single slot")
    void testSortSlotsSingleSlot() {
        WorkerSlot workerSlot = slot("nodeA", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Collections.singletonList(workerSlot));

        assertNotNull(result);
        assertEquals(Collections.singletonList(workerSlot), result);
    }

    @Test
    @DisplayName("sortSlots sorts ports in ascending order on one node")
    void testSortSlotsSameNodeAscendingPorts() {
        WorkerSlot s1 = slot("nodeA", 6702);
        WorkerSlot s2 = slot("nodeA", 6700);
        WorkerSlot s3 = slot("nodeA", 6701);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(s1, s2, s3));

        assertEquals(Arrays.asList(s2, s3, s1), result);
    }

    @Test
    @DisplayName("sortSlots prioritizes nodes with more slots")
    void testSortSlotsGroupsByDescendingSize() {
        WorkerSlot a1 = slot("nodeA", 6700);
        WorkerSlot a2 = slot("nodeA", 6701);
        WorkerSlot a3 = slot("nodeA", 6702);
        WorkerSlot b1 = slot("nodeB", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(b1, a3, a1, a2));

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(a1, result.get(0));
        assertEquals(b1, result.get(1));
        assertEquals(a2, result.get(2));
        assertEquals(a3, result.get(3));
    }

    @Test
    @DisplayName("sortSlots interleaves equally sized node groups")
    void testSortSlotsEqualGroupSizes() {
        WorkerSlot a1 = slot("nodeA", 6700);
        WorkerSlot a2 = slot("nodeA", 6701);
        WorkerSlot b1 = slot("nodeB", 6700);
        WorkerSlot b2 = slot("nodeB", 6701);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(b2, a2, b1, a1));

        assertEquals(Arrays.asList(a1, b1, a2, b2), result);
    }

    @Test
    @DisplayName("sortSlots interleaves multiple uneven node groups")
    void testSortSlotsMultipleUnevenGroups() {
        WorkerSlot a1 = slot("nodeA", 6700);
        WorkerSlot a2 = slot("nodeA", 6701);
        WorkerSlot a3 = slot("nodeA", 6702);
        WorkerSlot b1 = slot("nodeB", 6700);
        WorkerSlot b2 = slot("nodeB", 6701);
        WorkerSlot c1 = slot("nodeC", 6700);

        List<WorkerSlot> input =
                Arrays.asList(c1, a3, b2, a1, b1, a2);

        List<WorkerSlot> result = EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(6, result.size());
        assertEquals(Arrays.asList(a1, b1, c1, a2, b2, a3), result);
    }

    @Test
    @DisplayName("sortSlots does not modify the original input list")
    void testSortSlotsDoesNotModifyInput() {
        List<WorkerSlot> input = new ArrayList<>(Arrays.asList(
                slot("nodeB", 6702),
                slot("nodeA", 6701),
                slot("nodeA", 6700)));

        List<WorkerSlot> original = new ArrayList<>(input);

        EvenScheduler.sortSlots(input);

        assertEquals(original, input);
    }

    @Test
    @DisplayName("sortSlots preserves all input slots")
    void testSortSlotsPreservesAllSlots() {
        List<WorkerSlot> input = Arrays.asList(
                slot("nodeC", 6700),
                slot("nodeA", 6702),
                slot("nodeB", 6701),
                slot("nodeA", 6700),
                slot("nodeB", 6700));

        List<WorkerSlot> result = EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(input.size(), result.size());
        assertEquals(new HashSet<>(input), new HashSet<>(result));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles missing assignment")
    void testGetAliveAssignedNoAssignment() {
        when(cluster.getAssignmentById("topology-1")).thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology-1");

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles empty assignment")
    void testGetAliveAssignedEmptyAssignment() {
        SchedulerAssignment assignment = mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology-1");

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors reverses one assignment")
    void testGetAliveAssignedSingleExecutor() {
        WorkerSlot workerSlot = slot("nodeA", 6700);
        ExecutorDetails executor = executor(1, 2);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);

        Map<ExecutorDetails, WorkerSlot> executorToSlot = new HashMap<>();
        executorToSlot.put(executor, workerSlot);

        when(assignment.getExecutorToSlot()).thenReturn(executorToSlot);
        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology-1");

        assertEquals(1, result.size());
        assertEquals(Collections.singletonList(executor),
                result.get(workerSlot));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors groups executors by slot")
    void testGetAliveAssignedMultipleExecutorsSameSlot() {
        WorkerSlot workerSlot = slot("nodeA", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        Map<ExecutorDetails, WorkerSlot> executorToSlot = new HashMap<>();
        executorToSlot.put(e1, workerSlot);
        executorToSlot.put(e2, workerSlot);
        executorToSlot.put(e3, workerSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot()).thenReturn(executorToSlot);
        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology-1");

        assertEquals(1, result.size());
        assertEquals(
                new HashSet<>(Arrays.asList(e1, e2, e3)),
                new HashSet<>(result.get(workerSlot)));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles multiple slots")
    void testGetAliveAssignedMultipleSlots() {
        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6701);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        Map<ExecutorDetails, WorkerSlot> executorToSlot = new HashMap<>();
        executorToSlot.put(e1, s1);
        executorToSlot.put(e2, s2);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot()).thenReturn(executorToSlot);
        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology-1");

        assertEquals(2, result.size());
        assertEquals(Collections.singletonList(e1), result.get(s1));
        assertEquals(Collections.singletonList(e2), result.get(s2));
    }

    @Test
    @DisplayName("prepare accepts an empty configuration")
    void testPrepareEmptyConfiguration() {
        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(() ->
                scheduler.prepare(Collections.emptyMap(), metricsRegistry));
    }

    @Test
    @DisplayName("prepare accepts null arguments")
    void testPrepareNullArguments() {
        assertDoesNotThrow(() -> scheduler.prepare(null, null));
    }

    @Test
    @DisplayName("prepare accepts a populated configuration")
    void testPreparePopulatedConfiguration() {
        Map<String, Object> conf = new HashMap<>();
        conf.put("worker.count", 3);
        conf.put("scheduler.enabled", true);

        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(() -> scheduler.prepare(conf, metricsRegistry));

        verifyNoInteractions(metricsRegistry);
    }

    @Test
    @DisplayName("config returns an empty map")
    void testConfigReturnsEmptyMap() {
        Map<String, Map<String, Double>> result = scheduler.config();

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("config returns an immutable map")
    void testConfigReturnsImmutableMap() {
        Map<String, Map<String, Double>> result = scheduler.config();

        assertThrows(UnsupportedOperationException.class,
                () -> result.put("test", Collections.emptyMap()));
    }

    @Test
    @DisplayName("config returns consistent results")
    void testConfigConsistentResults() {
        assertEquals(scheduler.config(), scheduler.config());
        assertEquals(Collections.emptyMap(), scheduler.config());
    }

    @Test
    @DisplayName("schedule handles no topologies requiring scheduling")
    void testScheduleNoTopologies() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles no topologies")
    void testScheduleTopologiesEvenlyNoTopologies() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        assertDoesNotThrow(() ->
                EvenScheduler.scheduleTopologiesEvenly(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule assigns one executor to one available slot")
    void testScheduleSingleExecutorSingleSlot() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                Collections.singleton(e1));

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Collections.singletonList(e1)));
    }

    @Test
    @DisplayName("schedule distributes executors across multiple slots")
    void testScheduleMultipleExecutorsMultipleSlots() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2, e3, e4)));

        configureScheduling(topology, Arrays.asList(s2, s1));

        scheduler.schedule(topologies, cluster);

        verifyAssignmentIgnoringOrder(s1, "topology-1", e1, e3);
        verifyAssignmentIgnoringOrder(s2, "topology-1", e2, e4);
    }

    @Test
    @DisplayName("schedule assigns all executors regardless of list ordering")
    void testScheduleSortsExecutorsByStartTask() {
        ExecutorDetails e1 = executor(10, 10);
        ExecutorDetails e2 = executor(1, 1);
        ExecutorDetails e3 = executor(5, 5);

        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verifyAssignmentIgnoringOrder(s1, "topology-1", e1, e2, e3);
    }


    @Test
    @DisplayName("schedule limits assignments to requested worker count")
    void testScheduleRespectsWorkerCount() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);
        WorkerSlot s3 = slot("nodeC", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(topology, Arrays.asList(s1, s2, s3));

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                eq("topology-1"),
                anyList());

        verify(cluster, never()).assign(
                eq(s3),
                anyString(),
                anyList());

        assertAssignedExactly(
                "topology-1",
                new HashSet<>(Arrays.asList(e1, e2, e3)),
                2);
    }

    @Test
    @DisplayName("schedule uses all available slots when workers exceed capacity")
    void testScheduleWorkersExceedAvailableSlots() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                10,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(topology, Arrays.asList(s1, s2));

        scheduler.schedule(topologies, cluster);

        assertAssignedExactly(
                "topology-1",
                new HashSet<>(Arrays.asList(e1, e2, e3)),
                2);
    }

    @Test
    @DisplayName("schedule does not assign when no slots are available")
    void testScheduleNoAvailableSlots() {
        ExecutorDetails e1 = executor(1, 1);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                Collections.singleton(e1));

        configureScheduling(topology, Collections.emptyList());

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles zero requested workers")
    void testScheduleZeroWorkers() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                0,
                Collections.singleton(e1));

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles negative requested workers")
    void testScheduleNegativeWorkers() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                -5,
                Collections.singleton(e1));

        configureScheduling(topology, Collections.singletonList(s1));

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles topology without executors")
    void testScheduleNoExecutors() {
        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                Collections.emptySet());

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule preserves already assigned executors")
    void testSchedulePreservesAliveExecutors() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot existingSlot = slot("nodeA", 6700);
        WorkerSlot availableSlot = slot("nodeB", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot);
        existing.put(e2, existingSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(
                topology,
                Collections.singletonList(availableSlot));

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(availableSlot),
                eq("topology-1"),
                eq(Collections.singletonList(e3)));

        verify(cluster, never()).assign(
                eq(existingSlot),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule does not reassign executors already alive")
    void testScheduleAllExecutorsAlreadyAssigned() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot existingSlot = slot("nodeA", 6700);
        WorkerSlot availableSlot = slot("nodeB", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot);
        existing.put(e2, existingSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2)));

        configureScheduling(
                topology,
                Collections.singletonList(availableSlot));

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles more alive slots than requested workers")
    void testScheduleAliveSlotsExceedRequestedWorkers() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot existingSlot1 = slot("nodeA", 6700);
        WorkerSlot existingSlot2 = slot("nodeB", 6700);
        WorkerSlot availableSlot = slot("nodeC", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot1);
        existing.put(e2, existingSlot2);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(
                topology,
                Collections.singletonList(availableSlot));

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles no available slots with alive assignments")
    void testScheduleNoAvailableSlotsWithAliveAssignments() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot existingSlot = slot("nodeA", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2)));

        configureScheduling(topology, Collections.emptyList());

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles multiple topologies")
    void testScheduleMultipleTopologies() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);

        TopologyDetails topology1 = mockTopology(
                "topology-1",
                "Topology One",
                1,
                Collections.singleton(e1));

        TopologyDetails topology2 = mockTopology(
                "topology-2",
                "Topology Two",
                1,
                Collections.singleton(e2));

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(topology1, topology2));

        when(cluster.getAvailableSlots())
                .thenReturn(
                        Collections.singletonList(s1),
                        Collections.singletonList(s2));

        when(cluster.getAssignmentById("topology-1")).thenReturn(null);
        when(cluster.getAssignmentById("topology-2")).thenReturn(null);

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Collections.singletonList(e1)));

        verify(cluster).assign(
                eq(s2),
                eq("topology-2"),
                eq(Collections.singletonList(e2)));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly assigns executors directly")
    void testScheduleTopologiesEvenlyDirectly() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                Collections.singleton(e1));

        configureScheduling(topology, Collections.singletonList(s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Collections.singletonList(e1)));
    }

    @Test
    @DisplayName("schedule uses deterministic round-robin executor distribution")
    void testScheduleRoundRobinDistribution() {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 7; i++) {
            executors.add(executor(i, i));
        }

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);
        WorkerSlot s3 = slot("nodeC", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                3,
                executors);

        configureScheduling(topology, Arrays.asList(s3, s1, s2));

        scheduler.schedule(topologies, cluster);

        verifyAssignmentIgnoringOrder(
                s1,
                "topology-1",
                executor(1, 1),
                executor(4, 4),
                executor(7, 7));

        verifyAssignmentIgnoringOrder(
                s2,
                "topology-1",
                executor(2, 2),
                executor(5, 5));

        verifyAssignmentIgnoringOrder(
                s3,
                "topology-1",
                executor(3, 3),
                executor(6, 6));
    }

    @Test
    @DisplayName("schedule uses fewer slots when workers are fewer than slots")
    void testScheduleMoreSlotsThanWorkers() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);
        WorkerSlot s3 = slot("nodeC", 6700);
        WorkerSlot s4 = slot("nodeD", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2)));

        configureScheduling(
                topology,
                Arrays.asList(s4, s3, s2, s1));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Collections.singletonList(e1)));

        verify(cluster).assign(
                eq(s2),
                eq("topology-1"),
                eq(Collections.singletonList(e2)));

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                eq("topology-1"),
                anyList());
    }

    @Test
    @DisplayName("schedule assigns all executors when only one slot is available")
    void testScheduleManyExecutorsOneSlot() {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 20; i++) {
            executors.add(executor(i, i));
        }

        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                executors);

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        @SuppressWarnings("unchecked")
        org.mockito.ArgumentCaptor<List<ExecutorDetails>> captor =
                org.mockito.ArgumentCaptor.forClass(List.class);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                captor.capture());

        List<ExecutorDetails> assigned = captor.getValue();

        assertNotNull(assigned);
        assertEquals(20, assigned.size());
        assertEquals(executors, new HashSet<>(assigned));

        assertEquals(20, new HashSet<>(assigned).size(),
                "No executor should be assigned more than once");
    }

    @Test
    @DisplayName("schedule does not duplicate executor assignments")
    void testScheduleNoDuplicateExecutorAssignments() {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 9; i++) {
            executors.add(executor(i, i));
        }

        List<WorkerSlot> slots = Arrays.asList(
                slot("nodeA", 6700),
                slot("nodeB", 6700),
                slot("nodeC", 6700));

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                3,
                executors);

        configureScheduling(topology, slots);

        scheduler.schedule(topologies, cluster);

        assertAssignedExactly("topology-1", executors, 3);
    }

    @Test
    @DisplayName("schedule ignores Topologies argument and uses cluster state")
    void testScheduleUsesClusterSchedulingState() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                Collections.singleton(e1));

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verifyNoInteractions(topologies);

        verify(cluster).needsSchedulingTopologies();

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Collections.singletonList(e1)));
    }

    @Test
    @DisplayName("schedule handles null Topologies when cluster is valid")
    void testScheduleNullTopologies() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        assertDoesNotThrow(() -> scheduler.schedule(null, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles executors with task ranges")
    void testScheduleExecutorTaskRanges() {
        ExecutorDetails e1 = executor(1, 3);
        ExecutorDetails e2 = executor(4, 6);
        ExecutorDetails e3 = executor(7, 9);

        WorkerSlot s1 = slot("nodeA", 6700);
        WorkerSlot s2 = slot("nodeB", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                2,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(topology, Arrays.asList(s1, s2));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Arrays.asList(e1, e3)));

        verify(cluster).assign(
                eq(s2),
                eq("topology-1"),
                eq(Collections.singletonList(e2)));
    }

    @Test
    @DisplayName("schedule handles negative executor start tasks")
    void testScheduleNegativeExecutorStartTasks() {
        ExecutorDetails e1 = executor(-10, -5);
        ExecutorDetails e2 = executor(1, 1);
        ExecutorDetails e3 = executor(5, 5);

        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verifyAssignmentIgnoringOrder(s1, "topology-1", e1, e2, e3);
    }

    @Test
    @DisplayName("schedule handles executor start-task integer boundaries")
    void testScheduleExecutorIntegerBoundaries() {
        ExecutorDetails e1 =
                executor(Integer.MIN_VALUE, Integer.MIN_VALUE);

        ExecutorDetails e2 = executor(0, 0);

        ExecutorDetails e3 =
                executor(Integer.MAX_VALUE, Integer.MAX_VALUE);

        WorkerSlot s1 = slot("nodeA", 6700);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                1,
                new HashSet<>(Arrays.asList(e1, e2, e3)));

        configureScheduling(topology, Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq("topology-1"),
                eq(Arrays.asList(e1, e2, e3)));
    }

    @Test
    @DisplayName("sortSlots handles integer boundary port values")
    void testSortSlotsIntegerBoundaryPorts() {
        WorkerSlot s1 = slot("nodeA", Integer.MAX_VALUE);
        WorkerSlot s2 = slot("nodeA", Integer.MIN_VALUE);
        WorkerSlot s3 = slot("nodeA", 0);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(s1, s2, s3));

        assertEquals(Arrays.asList(s2, s3, s1), result);
    }

    @Test
    @DisplayName("schedule assigns only executors missing from alive assignments")
    void testScheduleOnlyMissingExecutors() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);
        ExecutorDetails e5 = executor(5, 5);

        WorkerSlot existingSlot = slot("nodeA", 6700);
        WorkerSlot newSlot1 = slot("nodeB", 6700);
        WorkerSlot newSlot2 = slot("nodeC", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot);
        existing.put(e2, existingSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                3,
                new HashSet<>(Arrays.asList(e1, e2, e3, e4, e5)));

        configureScheduling(
                topology,
                Arrays.asList(newSlot1, newSlot2));

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        scheduler.schedule(topologies, cluster);

        verifyAssignmentIgnoringOrder(
                newSlot1, "topology-1", e3, e5);

        verifyAssignmentIgnoringOrder(
                newSlot2, "topology-1", e4);

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                eq("topology-1"),
                anyList());
    }

    @Test
    @DisplayName("schedule handles zero workers with existing assignments")
    void testScheduleZeroWorkersWithExistingAssignments() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot existingSlot = slot("nodeA", 6700);
        WorkerSlot availableSlot = slot("nodeB", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                0,
                new HashSet<>(Arrays.asList(e1, e2)));

        configureScheduling(
                topology,
                Collections.singletonList(availableSlot));

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule handles negative workers with existing assignments")
    void testScheduleNegativeWorkersWithExistingAssignments() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot existingSlot = slot("nodeA", 6700);
        WorkerSlot availableSlot = slot("nodeB", 6700);

        Map<ExecutorDetails, WorkerSlot> existing = new HashMap<>();
        existing.put(e1, existingSlot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(existing);

        TopologyDetails topology = mockTopology(
                "topology-1",
                "Topology One",
                -10,
                new HashSet<>(Arrays.asList(e1, e2)));

        configureScheduling(
                topology,
                Collections.singletonList(availableSlot));

        when(cluster.getAssignmentById("topology-1"))
                .thenReturn(assignment);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }
}

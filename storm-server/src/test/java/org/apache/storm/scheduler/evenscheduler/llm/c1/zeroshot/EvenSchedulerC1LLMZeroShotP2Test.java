package org.apache.storm.scheduler.evenscheduler.llm.c1.zeroshot;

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
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class EvenSchedulerC1LLMZeroShotP2Test {

    private EvenScheduler scheduler;
    private Cluster cluster;
    private Topologies topologies;
    private TopologyDetails topology;

    private static final String TOPOLOGY_ID = "topology-1";

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
        topology = mock(TopologyDetails.class);

        when(topology.getId()).thenReturn(TOPOLOGY_ID);
        when(topology.getName()).thenReturn("TestTopology");
    }

    private WorkerSlot createSlot(String nodeId, int port) {
        return new WorkerSlot(nodeId, port);
    }

    private ExecutorDetails createExecutor(int startTask, int endTask) {
        return new ExecutorDetails(startTask, endTask);
    }

    private Set<ExecutorDetails> createExecutors(int count) {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= count; i++) {
            executors.add(createExecutor(i, i));
        }

        return executors;
    }

    private void configureTopology(
            TopologyDetails topologyDetails,
            String topologyId,
            int numWorkers,
            Set<ExecutorDetails> executors) {

        when(topologyDetails.getId()).thenReturn(topologyId);
        when(topologyDetails.getNumWorkers()).thenReturn(numWorkers);
        when(topologyDetails.getExecutors()).thenReturn(executors);
    }

    private void configureNoExistingAssignment(String topologyId) {
        when(cluster.getAssignmentById(topologyId)).thenReturn(null);
    }

    private void configureExistingAssignment(
            String topologyId,
            Map<ExecutorDetails, WorkerSlot> assignments) {

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot()).thenReturn(assignments);
        when(cluster.getAssignmentById(topologyId)).thenReturn(assignment);
    }

    private Map<ExecutorDetails, WorkerSlot> captureAssignments(
            Cluster cluster,
            String topologyId) {

        Map<ExecutorDetails, WorkerSlot> result = new HashMap<>();

        org.mockito.ArgumentCaptor<WorkerSlot> slotCaptor =
                org.mockito.ArgumentCaptor.forClass(WorkerSlot.class);

        org.mockito.ArgumentCaptor<List> executorCaptor =
                org.mockito.ArgumentCaptor.forClass(List.class);

        verify(cluster, atLeastOnce()).assign(
                slotCaptor.capture(),
                eq(topologyId),
                executorCaptor.capture()
        );

        List<WorkerSlot> slots = slotCaptor.getAllValues();
        List<List> executorLists = executorCaptor.getAllValues();

        for (int i = 0; i < slots.size(); i++) {
            WorkerSlot slot = slots.get(i);

            for (Object executor : executorLists.get(i)) {
                result.put((ExecutorDetails) executor, slot);
            }
        }

        return result;
    }

    // ============================================================
    // Tests for sortSlots()
    // ============================================================

    @Test
    @DisplayName("sortSlots returns null for null input")
    void testSortSlotsWithNullInput() {
        assertNull(EvenScheduler.sortSlots(null));
    }

    @Test
    @DisplayName("sortSlots returns null for empty input")
    void testSortSlotsWithEmptyInput() {
        assertNull(EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    @DisplayName("sortSlots handles a single worker slot")
    void testSortSlotsWithSingleSlot() {
        WorkerSlot slot = createSlot("node1", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Collections.singletonList(slot));

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(slot, result.get(0));
    }

    @Test
    @DisplayName("sortSlots sorts ports in ascending order on one node")
    void testSortSlotsSingleNodeSortsPortsAscending() {
        WorkerSlot slot1 = createSlot("node1", 6702);
        WorkerSlot slot2 = createSlot("node1", 6700);
        WorkerSlot slot3 = createSlot("node1", 6701);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(slot1, slot2, slot3)
        );

        assertNotNull(result);
        assertEquals(
                Arrays.asList(slot2, slot3, slot1),
                result
        );
    }

    @Test
    @DisplayName("sortSlots preserves all slots across multiple nodes")
    void testSortSlotsPreservesAllSlots() {
        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node3", 6702),
                createSlot("node1", 6701),
                createSlot("node2", 6700),
                createSlot("node1", 6700),
                createSlot("node3", 6700)
        );

        List<WorkerSlot> result = EvenScheduler.sortSlots(slots);

        assertNotNull(result);
        assertEquals(slots.size(), result.size());
        assertEquals(new HashSet<>(slots), new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots prioritizes nodes with more available slots")
    void testSortSlotsPrioritizesLargerNodeGroups() {
        WorkerSlot node1Slot1 = createSlot("node1", 6700);
        WorkerSlot node1Slot2 = createSlot("node1", 6701);
        WorkerSlot node1Slot3 = createSlot("node1", 6702);
        WorkerSlot node2Slot1 = createSlot("node2", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(
                        node2Slot1,
                        node1Slot3,
                        node1Slot1,
                        node1Slot2
                )
        );

        assertNotNull(result);
        assertEquals(4, result.size());
        assertEquals(node1Slot1, result.get(0));
        assertEquals(new HashSet<>(Arrays.asList(
                node1Slot1, node1Slot2, node1Slot3, node2Slot1
        )), new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots interleaves slots from equally sized nodes")
    void testSortSlotsInterleavesEqualNodeGroups() {
        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6701),
                createSlot("node2", 6701),
                createSlot("node1", 6700),
                createSlot("node2", 6700)
        );

        List<WorkerSlot> result = EvenScheduler.sortSlots(slots);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(createSlot("node1", 6700), result.get(0));
        assertEquals(createSlot("node2", 6700), result.get(1));
        assertEquals(createSlot("node1", 6701), result.get(2));
        assertEquals(createSlot("node2", 6701), result.get(3));
    }

    @Test
    @DisplayName("sortSlots handles nodes with unequal slot counts")
    void testSortSlotsWithUnequalNodeGroups() {
        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node1", 6701),
                createSlot("node1", 6702),
                createSlot("node2", 6700),
                createSlot("node2", 6701),
                createSlot("node3", 6700)
        );

        List<WorkerSlot> result = EvenScheduler.sortSlots(slots);

        assertNotNull(result);
        assertEquals(6, result.size());
        assertEquals(new HashSet<>(slots), new HashSet<>(result));

        assertEquals("node1", result.get(0).getNodeId());
    }

    @Test
    @DisplayName("sortSlots does not modify the original input list")
    void testSortSlotsDoesNotModifyOriginalList() {
        List<WorkerSlot> slots = new ArrayList<>(Arrays.asList(
                createSlot("node1", 6702),
                createSlot("node1", 6700),
                createSlot("node1", 6701)
        ));

        List<WorkerSlot> original = new ArrayList<>(slots);

        EvenScheduler.sortSlots(slots);

        assertEquals(original, slots);
    }

    @Test
    @DisplayName("sortSlots handles a large number of worker slots")
    void testSortSlotsWithManySlots() {
        List<WorkerSlot> slots = new ArrayList<>();

        for (int node = 0; node < 10; node++) {
            for (int port = 6700; port < 6710; port++) {
                slots.add(createSlot("node" + node, port));
            }
        }

        Collections.reverse(slots);

        List<WorkerSlot> result = EvenScheduler.sortSlots(slots);

        assertNotNull(result);
        assertEquals(100, result.size());
        assertEquals(new HashSet<>(slots), new HashSet<>(result));
    }

    // ============================================================
    // Tests for getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles missing assignment")
    void testGetAliveAssignedWorkerSlotExecutorsNoAssignment() {
        configureNoExistingAssignment(TOPOLOGY_ID);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID
                );

        assertNotNull(result);
        assertTrue(result.isEmpty());

        verify(cluster).getAssignmentById(TOPOLOGY_ID);
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles empty assignment")
    void testGetAliveAssignedWorkerSlotExecutorsEmptyAssignment() {
        configureExistingAssignment(
                TOPOLOGY_ID,
                Collections.emptyMap()
        );

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID
                );

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors reverses one assignment")
    void testGetAliveAssignedWorkerSlotExecutorsSingleAssignment() {
        ExecutorDetails executor = createExecutor(1, 1);
        WorkerSlot slot = createSlot("node1", 6700);

        Map<ExecutorDetails, WorkerSlot> assignments = new HashMap<>();
        assignments.put(executor, slot);

        configureExistingAssignment(TOPOLOGY_ID, assignments);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID
                );

        assertEquals(1, result.size());
        assertTrue(result.containsKey(slot));
        assertEquals(
                Collections.singletonList(executor),
                result.get(slot)
        );
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors groups executors sharing a slot")
    void testGetAliveAssignedWorkerSlotExecutorsSharedSlot() {
        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        WorkerSlot slot = createSlot("node1", 6700);

        Map<ExecutorDetails, WorkerSlot> assignments = new HashMap<>();
        assignments.put(executor1, slot);
        assignments.put(executor2, slot);
        assignments.put(executor3, slot);

        configureExistingAssignment(TOPOLOGY_ID, assignments);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID
                );

        assertEquals(1, result.size());
        assertEquals(3, result.get(slot).size());

        assertEquals(
                new HashSet<>(Arrays.asList(
                        executor1, executor2, executor3
                )),
                new HashSet<>(result.get(slot))
        );
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles multiple slots")
    void testGetAliveAssignedWorkerSlotExecutorsMultipleSlots() {
        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        Map<ExecutorDetails, WorkerSlot> assignments = new HashMap<>();
        assignments.put(executor1, slot1);
        assignments.put(executor2, slot2);
        assignments.put(executor3, slot1);

        configureExistingAssignment(TOPOLOGY_ID, assignments);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID
                );

        assertEquals(2, result.size());

        assertEquals(
                new HashSet<>(Arrays.asList(executor1, executor3)),
                new HashSet<>(result.get(slot1))
        );

        assertEquals(
                Collections.singletonList(executor2),
                result.get(slot2)
        );
    }

    // ============================================================
    // Tests for prepare()
    // ============================================================

    @Test
    @DisplayName("prepare accepts an empty configuration")
    void testPrepareWithEmptyConfiguration() {
        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(() ->
                scheduler.prepare(
                        Collections.emptyMap(),
                        metricsRegistry
                )
        );
    }

    @Test
    @DisplayName("prepare accepts a populated configuration")
    void testPrepareWithPopulatedConfiguration() {
        Map<String, Object> configuration = new HashMap<>();
        configuration.put("test.key", "test.value");
        configuration.put("worker.count", 3);

        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(() ->
                scheduler.prepare(configuration, metricsRegistry)
        );

        verifyNoInteractions(metricsRegistry);
    }

    @Test
    @DisplayName("prepare accepts null arguments")
    void testPrepareWithNullArguments() {
        assertDoesNotThrow(() ->
                scheduler.prepare(null, null)
        );
    }

    // ============================================================
    // Tests for config()
    // ============================================================

    @Test
    @DisplayName("config returns a non-null empty map")
    void testConfigReturnsEmptyMap() {
        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("config returns an immutable map")
    void testConfigReturnsImmutableMap() {
        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertThrows(
                UnsupportedOperationException.class,
                () -> result.put("test", new HashMap<>())
        );
    }

    @Test
    @DisplayName("config produces consistent results")
    void testConfigConsistency() {
        Map<String, Map<String, Double>> first =
                scheduler.config();

        Map<String, Map<String, Double>> second =
                scheduler.config();

        assertEquals(first, second);
        assertTrue(first.isEmpty());
        assertTrue(second.isEmpty());
    }

    // ============================================================
    // Tests for scheduleTopologiesEvenly()
    // ============================================================

    @Test
    @DisplayName("scheduleTopologiesEvenly handles no topologies")
    void testScheduleTopologiesEvenlyNoTopologies() {
        doReturn(Collections.emptyList())
                .when(cluster).needsSchedulingTopologies();

        assertDoesNotThrow(() ->
                EvenScheduler.scheduleTopologiesEvenly(
                        topologies,
                        cluster
                )
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly schedules a single executor")
    void testScheduleTopologiesEvenlySingleExecutor() {
        ExecutorDetails executor = createExecutor(1, 1);
        WorkerSlot slot = createSlot("node1", 6700);

        configureTopology(
                topology,
                TOPOLOGY_ID,
                1,
                Collections.singleton(executor)
        );

        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.singletonList(slot));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster).assign(
                eq(slot),
                eq(TOPOLOGY_ID),
                argThat(list ->
                        list.size() == 1 && list.contains(executor)
                )
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly assigns all executors")
    void testScheduleTopologiesEvenlyAssignsAllExecutors() {
        Set<ExecutorDetails> executors = createExecutors(6);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700),
                createSlot("node3", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 3, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(6, assignments.size());
        assertEquals(executors, assignments.keySet());
        assertEquals(new HashSet<>(slots),
                new HashSet<>(assignments.values()));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly distributes executors evenly")
    void testScheduleTopologiesEvenlyBalancesExecutors() {
        Set<ExecutorDetails> executors = createExecutors(9);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700),
                createSlot("node3", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 3, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        Map<WorkerSlot, Long> counts = assignments.values()
                .stream()
                .collect(Collectors.groupingBy(
                        slot -> slot,
                        Collectors.counting()
                ));

        assertEquals(3, counts.size());

        for (Long count : counts.values()) {
            assertEquals(3L, count.longValue());
        }
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles fewer slots than requested workers")
    void testScheduleTopologiesEvenlyInsufficientSlots() {
        Set<ExecutorDetails> executors = createExecutors(5);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 5, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(5, assignments.size());
        assertEquals(executors, assignments.keySet());

        assertTrue(
                new HashSet<>(slots).containsAll(assignments.values())
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly respects requested worker count")
    void testScheduleTopologiesEvenlyRespectsWorkerCount() {
        Set<ExecutorDetails> executors = createExecutors(8);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700),
                createSlot("node3", 6700),
                createSlot("node4", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 2, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(8, assignments.size());

        assertEquals(
                2,
                new HashSet<>(assignments.values()).size()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly does not assign when no slots exist")
    void testScheduleTopologiesEvenlyNoAvailableSlots() {
        configureTopology(
                topology,
                TOPOLOGY_ID,
                2,
                createExecutors(4)
        );

        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.emptyList());

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        assertDoesNotThrow(() ->
                EvenScheduler.scheduleTopologiesEvenly(
                        topologies,
                        cluster
                )
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles zero executors")
    void testScheduleTopologiesEvenlyZeroExecutors() {
        configureTopology(
                topology,
                TOPOLOGY_ID,
                2,
                Collections.emptySet()
        );

        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(
                Arrays.asList(
                        createSlot("node1", 6700),
                        createSlot("node2", 6700)
                )
        );

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles zero requested workers")
    void testScheduleTopologiesEvenlyZeroWorkers() {
        configureTopology(
                topology,
                TOPOLOGY_ID,
                0,
                createExecutors(3)
        );

        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(
                Collections.singletonList(
                        createSlot("node1", 6700)
                )
        );

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly preserves existing assignments")
    void testScheduleTopologiesEvenlyPreservesExistingAssignments() {
        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        Set<ExecutorDetails> executors = new HashSet<>(
                Arrays.asList(executor1, executor2, executor3)
        );

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot availableSlot = createSlot("node2", 6700);

        Map<ExecutorDetails, WorkerSlot> existingAssignments =
                new HashMap<>();

        existingAssignments.put(executor1, existingSlot);

        configureTopology(topology, TOPOLOGY_ID, 2, executors);

        configureExistingAssignment(
                TOPOLOGY_ID,
                existingAssignments
        );

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.singletonList(availableSlot));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster).assign(
                eq(availableSlot),
                eq(TOPOLOGY_ID),
                argThat(list ->
                        list.size() == 2
                                && list.contains(executor2)
                                && list.contains(executor3)
                                && !list.contains(executor1)
                )
        );

        verify(cluster, never()).assign(
                eq(existingSlot),
                eq(TOPOLOGY_ID),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly does not reassign alive executors")
    void testScheduleTopologiesEvenlyAllExecutorsAlreadyAssigned() {
        Set<ExecutorDetails> executors = createExecutors(3);

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot availableSlot = createSlot("node2", 6700);

        Map<ExecutorDetails, WorkerSlot> existingAssignments =
                new HashMap<>();

        for (ExecutorDetails executor : executors) {
            existingAssignments.put(executor, existingSlot);
        }

        configureTopology(topology, TOPOLOGY_ID, 2, executors);

        configureExistingAssignment(
                TOPOLOGY_ID,
                existingAssignments
        );

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.singletonList(availableSlot));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles no additional worker capacity")
    void testScheduleTopologiesEvenlyNoAdditionalCapacity() {
        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot availableSlot = createSlot("node2", 6700);

        Map<ExecutorDetails, WorkerSlot> existingAssignments =
                new HashMap<>();

        existingAssignments.put(executor1, existingSlot);

        configureTopology(
                topology,
                TOPOLOGY_ID,
                1,
                new HashSet<>(Arrays.asList(
                        executor1, executor2
                ))
        );

        configureExistingAssignment(
                TOPOLOGY_ID,
                existingAssignments
        );

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.singletonList(availableSlot));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly schedules multiple topologies")
    void testScheduleTopologiesEvenlyMultipleTopologies() {
        TopologyDetails topology2 = mock(TopologyDetails.class);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        configureTopology(
                topology,
                TOPOLOGY_ID,
                1,
                Collections.singleton(executor1)
        );

        configureTopology(
                topology2,
                "topology-2",
                1,
                Collections.singleton(executor2)
        );

        configureNoExistingAssignment(TOPOLOGY_ID);
        configureNoExistingAssignment("topology-2");

        when(cluster.getAvailableSlots())
                .thenReturn(Arrays.asList(slot1, slot2));

        doReturn(Arrays.asList(topology, topology2))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        verify(cluster).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                argThat(list ->
                        list.size() == 1
                                && list.contains(executor1)
                )
        );

        verify(cluster).assign(
                any(WorkerSlot.class),
                eq("topology-2"),
                argThat(list ->
                        list.size() == 1
                                && list.contains(executor2)
                )
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly distributes non-divisible executor counts")
    void testScheduleTopologiesEvenlyNonDivisibleExecutorCount() {
        Set<ExecutorDetails> executors = createExecutors(7);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700),
                createSlot("node3", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 3, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(7, assignments.size());

        Map<WorkerSlot, Long> counts = assignments.values()
                .stream()
                .collect(Collectors.groupingBy(
                        slot -> slot,
                        Collectors.counting()
                ));

        assertEquals(3, counts.size());

        long minimum = Collections.min(counts.values());
        long maximum = Collections.max(counts.values());

        assertTrue(maximum - minimum <= 1);
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly assigns executors in task order")
    void testScheduleTopologiesEvenlyExecutorTaskOrdering() {
        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);
        ExecutorDetails executor4 = createExecutor(4, 4);

        Set<ExecutorDetails> executors = new HashSet<>(
                Arrays.asList(
                        executor4,
                        executor2,
                        executor1,
                        executor3
                )
        );

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        configureTopology(topology, TOPOLOGY_ID, 2, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots())
                .thenReturn(Arrays.asList(slot1, slot2));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(4, assignments.size());

        assertEquals(assignments.get(executor1),
                assignments.get(executor3));

        assertEquals(assignments.get(executor2),
                assignments.get(executor4));

        assertNotEquals(assignments.get(executor1),
                assignments.get(executor2));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles more workers than executors")
    void testScheduleTopologiesEvenlyMoreWorkersThanExecutors() {
        Set<ExecutorDetails> executors = createExecutors(2);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700),
                createSlot("node3", 6700),
                createSlot("node4", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 4, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(2, assignments.size());
        assertEquals(executors, assignments.keySet());

        assertTrue(slots.containsAll(assignments.values()));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles a large executor set")
    void testScheduleTopologiesEvenlyLargeExecutorSet() {
        Set<ExecutorDetails> executors = createExecutors(100);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700),
                createSlot("node3", 6700),
                createSlot("node4", 6700),
                createSlot("node5", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 5, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster
        );

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(100, assignments.size());
        assertEquals(executors, assignments.keySet());

        Map<WorkerSlot, Long> counts = assignments.values()
                .stream()
                .collect(Collectors.groupingBy(
                        slot -> slot,
                        Collectors.counting()
                ));

        assertEquals(5, counts.size());

        for (Long count : counts.values()) {
            assertEquals(20L, count.longValue());
        }
    }

    // ============================================================
    // Tests for schedule()
    // ============================================================

    @Test
    @DisplayName("schedule delegates scheduling when no topologies need scheduling")
    void testScheduleWithNoTopologies() {
        doReturn(Collections.emptyList())
                .when(cluster).needsSchedulingTopologies();

        assertDoesNotThrow(() ->
                scheduler.schedule(topologies, cluster)
        );

        verify(cluster).needsSchedulingTopologies();

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("schedule assigns executors to available worker slots")
    void testScheduleAssignsExecutors() {
        Set<ExecutorDetails> executors = createExecutors(4);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node2", 6700)
        );

        configureTopology(topology, TOPOLOGY_ID, 2, executors);
        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots()).thenReturn(slots);

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        scheduler.schedule(topologies, cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(cluster, TOPOLOGY_ID);

        assertEquals(4, assignments.size());
        assertEquals(executors, assignments.keySet());

        assertEquals(
                2,
                new HashSet<>(assignments.values()).size()
        );
    }

    @Test
    @DisplayName("schedule handles unavailable worker slots")
    void testScheduleWithNoAvailableSlots() {
        configureTopology(
                topology,
                TOPOLOGY_ID,
                2,
                createExecutors(4)
        );

        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.emptyList());

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        assertDoesNotThrow(() ->
                scheduler.schedule(topologies, cluster)
        );

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("schedule does not duplicate existing executor assignments")
    void testScheduleDoesNotDuplicateExistingAssignments() {
        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot availableSlot = createSlot("node2", 6700);

        Map<ExecutorDetails, WorkerSlot> existingAssignments =
                new HashMap<>();

        existingAssignments.put(executor1, existingSlot);

        configureTopology(
                topology,
                TOPOLOGY_ID,
                2,
                new HashSet<>(Arrays.asList(
                        executor1, executor2
                ))
        );

        configureExistingAssignment(
                TOPOLOGY_ID,
                existingAssignments
        );

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.singletonList(availableSlot));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(availableSlot),
                eq(TOPOLOGY_ID),
                argThat(list ->
                        list.size() == 1
                                && list.contains(executor2)
                                && !list.contains(executor1)
                )
        );
    }

    @Test
    @DisplayName("schedule can be invoked repeatedly without errors")
    void testScheduleRepeatedInvocation() {
        doReturn(Collections.emptyList())
                .when(cluster).needsSchedulingTopologies();

        assertDoesNotThrow(() -> {
            scheduler.schedule(topologies, cluster);
            scheduler.schedule(topologies, cluster);
        });

        verify(cluster, times(2)).needsSchedulingTopologies();

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList()
        );
    }

    @Test
    @DisplayName("schedule uses cluster scheduling information")
    void testScheduleUsesClusterInformation() {
        ExecutorDetails executor = createExecutor(1, 1);
        WorkerSlot slot = createSlot("node1", 6700);

        configureTopology(
                topology,
                TOPOLOGY_ID,
                1,
                Collections.singleton(executor)
        );

        configureNoExistingAssignment(TOPOLOGY_ID);

        when(cluster.getAvailableSlots())
                .thenReturn(Collections.singletonList(slot));

        doReturn(Collections.singletonList(topology))
                .when(cluster).needsSchedulingTopologies();

        scheduler.schedule(topologies, cluster);

        verify(cluster).needsSchedulingTopologies();
        verify(cluster).getAvailableSlots();
        verify(cluster).getAssignmentById(TOPOLOGY_ID);

        verify(cluster).assign(
                eq(slot),
                eq(TOPOLOGY_ID),
                argThat(list -> list.contains(executor))
        );
    }
}
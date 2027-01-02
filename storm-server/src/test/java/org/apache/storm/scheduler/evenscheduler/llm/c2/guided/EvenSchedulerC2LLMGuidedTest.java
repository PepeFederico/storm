package org.apache.storm.scheduler.evenscheduler.llm.c2.guided;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.storm.metric.StormMetricsRegistry;
import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class EvenSchedulerC2LLMGuidedTest {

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
    }

    private WorkerSlot createSlot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private ExecutorDetails createExecutor(int start, int end) {
        return new ExecutorDetails(start, end);
    }

    private Set<ExecutorDetails> createExecutors(int count) {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= count; i++) {
            executors.add(createExecutor(i, i));
        }

        return executors;
    }

    private void configureTopology(
            Set<ExecutorDetails> executors,
            int workers,
            List<WorkerSlot> slots) {

        when(topology.getId()).thenReturn(TOPOLOGY_ID);
        when(topology.getName()).thenReturn("test-topology");
        when(topology.getExecutors()).thenReturn(executors);
        when(topology.getNumWorkers()).thenReturn(workers);

        when(topologies.getById(TOPOLOGY_ID)).thenReturn(topology);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));

        when(cluster.getAvailableSlots()).thenReturn(slots);
    }

    private List<ExecutorDetails> captureAssignedExecutors() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> captor =
                ArgumentCaptor.forClass(List.class);

        verify(cluster, atLeastOnce()).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                captor.capture());

        List<ExecutorDetails> result = new ArrayList<>();

        for (List<ExecutorDetails> list : captor.getAllValues()) {
            result.addAll(list);
        }

        return result;
    }

    // ============================================================
    // TESTS FOR sortSlots()
    // ============================================================

    @Test
    @DisplayName("sortSlots returns null for null input")
    void testSortSlotsNullInput() {
        assertNull(EvenScheduler.sortSlots(null));
    }

    @Test
    @DisplayName("sortSlots returns null for empty input")
    void testSortSlotsEmptyInput() {
        assertNull(
                EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    @DisplayName("sortSlots preserves a single slot")
    void testSortSlotsSingleSlot() {
        WorkerSlot slot = createSlot("node-A", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Collections.singletonList(slot));

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(slot, result.get(0));
    }

    @Test
    @DisplayName("sortSlots sorts ports in ascending order")
    void testSortSlotsAscendingPorts() {
        WorkerSlot slot1 = createSlot("node-A", 6702);
        WorkerSlot slot2 = createSlot("node-A", 6700);
        WorkerSlot slot3 = createSlot("node-A", 6701);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(slot1, slot2, slot3));

        assertNotNull(result);

        assertEquals(
                Arrays.asList(slot2, slot3, slot1),
                result);
    }

    @Test
    @DisplayName("sortSlots prioritizes groups with more slots")
    void testSortSlotsGroupSizePriority() {
        WorkerSlot a1 = createSlot("node-A", 6700);
        WorkerSlot a2 = createSlot("node-A", 6701);
        WorkerSlot a3 = createSlot("node-A", 6702);

        WorkerSlot b1 = createSlot("node-B", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(b1, a3, a1, a2));

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(a1, result.get(0));

        assertEquals(
                new HashSet<>(Arrays.asList(a1, a2, a3, b1)),
                new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots preserves all slots across multiple nodes")
    void testSortSlotsMultipleNodes() {
        WorkerSlot a1 = createSlot("node-A", 6700);
        WorkerSlot a2 = createSlot("node-A", 6701);

        WorkerSlot b1 = createSlot("node-B", 6700);
        WorkerSlot b2 = createSlot("node-B", 6701);

        WorkerSlot c1 = createSlot("node-C", 6700);

        List<WorkerSlot> input = Arrays.asList(
                b2, c1, a2, b1, a1);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(input.size(), result.size());

        assertEquals(
                new HashSet<>(input),
                new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots handles minimum and maximum port values")
    void testSortSlotsExtremePorts() {
        WorkerSlot low = createSlot("node-A", 0);
        WorkerSlot high = createSlot("node-A", Integer.MAX_VALUE);
        WorkerSlot middle = createSlot("node-A", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(high, middle, low));

        assertNotNull(result);

        assertEquals(
                Arrays.asList(low, middle, high),
                result);
    }

    @Test
    @DisplayName("sortSlots does not modify the original list")
    void testSortSlotsDoesNotModifyInput() {
        WorkerSlot a = createSlot("node-A", 6702);
        WorkerSlot b = createSlot("node-A", 6700);

        List<WorkerSlot> input = new ArrayList<>(
                Arrays.asList(a, b));

        List<WorkerSlot> original =
                new ArrayList<>(input);

        EvenScheduler.sortSlots(input);

        assertEquals(original, input);
    }

    @Test
    @DisplayName("sortSlots rejects null slot elements")
    void testSortSlotsNullElement() {
        List<WorkerSlot> input = new ArrayList<>();
        input.add(createSlot("node-A", 6700));
        input.add(null);

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.sortSlots(input));
    }

    // ============================================================
    // TESTS FOR getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Test
    @DisplayName("Returns empty map for null cluster")
    void testGetAliveAssignedNullCluster() {
        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        null, TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("Returns empty map for null topology ID")
    void testGetAliveAssignedNullTopologyId() {
        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, null);

        assertNotNull(result);
        assertTrue(result.isEmpty());

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("Returns empty map for empty topology ID")
    void testGetAliveAssignedEmptyTopologyId() {
        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "");

        assertNotNull(result);
        assertTrue(result.isEmpty());

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("Returns empty map when assignment is missing")
    void testGetAliveAssignedMissingAssignment() {
        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("Returns empty map for null executor mapping")
    void testGetAliveAssignedNullExecutorMap() {
        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("Returns empty map for empty executor mapping")
    void testGetAliveAssignedEmptyExecutorMap() {
        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("Correctly reverses executor-to-slot mapping")
    void testGetAliveAssignedValidMapping() {
        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        WorkerSlot slot1 = createSlot("node-A", 6700);
        WorkerSlot slot2 = createSlot("node-B", 6701);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        Map<ExecutorDetails, WorkerSlot> mapping =
                new HashMap<>();

        mapping.put(executor1, slot1);
        mapping.put(executor2, slot1);
        mapping.put(executor3, slot2);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(mapping);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(
                new HashSet<>(Arrays.asList(executor1, executor2)),
                new HashSet<>(result.get(slot1)));

        assertEquals(
                Collections.singleton(executor3),
                new HashSet<>(result.get(slot2)));
    }

    @Test
    @DisplayName("Propagates cluster lookup exceptions")
    void testGetAliveAssignedClusterException() {
        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenThrow(new IllegalStateException(
                        "Cluster unavailable"));

        assertThrows(
                IllegalStateException.class,
                () -> EvenScheduler
                        .getAliveAssignedWorkerSlotExecutors(
                                cluster, TOPOLOGY_ID));
    }

    // ============================================================
    // TESTS FOR scheduleTopologiesEvenly()
    // ============================================================

    @Test
    @DisplayName("Does nothing for null topologies")
    void testScheduleTopologiesNullTopologies() {
        assertDoesNotThrow(
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        null, cluster));

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("Does nothing for null cluster")
    void testScheduleTopologiesNullCluster() {
        assertDoesNotThrow(
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, null));

        verifyNoInteractions(topologies);
    }

    @Test
    @DisplayName("Does nothing when no topology needs scheduling")
    void testScheduleTopologiesEmptySchedulingList() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Skips null topology entries")
    void testScheduleTopologiesNullTopologyEntry() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(
                        Collections.singletonList(null));

        assertDoesNotThrow(
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Skips topology not registered in Topologies")
    void testScheduleTopologiesUnregisteredTopology() {
        when(topology.getId()).thenReturn(TOPOLOGY_ID);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(
                        Collections.singletonList(topology));

        when(topologies.getById(TOPOLOGY_ID))
                .thenReturn(null);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when no slots are available")
    void testScheduleTopologiesNoAvailableSlots() {
        configureTopology(
                createExecutors(3),
                2,
                Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when available slots are null")
    void testScheduleTopologiesNullAvailableSlots() {
        configureTopology(
                createExecutors(3),
                2,
                null);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when executor set is empty")
    void testScheduleTopologiesEmptyExecutors() {
        configureTopology(
                Collections.emptySet(),
                2,
                Arrays.asList(
                        createSlot("node-A", 6700),
                        createSlot("node-B", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when executor set is null")
    void testScheduleTopologiesNullExecutors() {
        configureTopology(
                null,
                2,
                Collections.singletonList(
                        createSlot("node-A", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when requested workers are zero")
    void testScheduleTopologiesZeroWorkers() {
        configureTopology(
                createExecutors(3),
                0,
                Collections.singletonList(
                        createSlot("node-A", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when requested workers are negative")
    void testScheduleTopologiesNegativeWorkers() {
        configureTopology(
                createExecutors(3),
                -1,
                Collections.singletonList(
                        createSlot("node-A", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Assigns all executors to a single available slot")
    void testScheduleTopologiesSingleSlot() {
        Set<ExecutorDetails> executors = createExecutors(4);

        WorkerSlot slot = createSlot("node-A", 6700);

        configureTopology(
                executors,
                1,
                Collections.singletonList(slot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, times(1)).assign(
                eq(slot),
                eq(TOPOLOGY_ID),
                anyList());

        List<ExecutorDetails> assigned =
                captureAssignedExecutors();

        assertEquals(executors, new HashSet<>(assigned));
        assertEquals(executors.size(), assigned.size());
    }

    @Test
    @DisplayName("Distributes executors across two worker slots")
    void testScheduleTopologiesTwoSlots() {
        Set<ExecutorDetails> executors = createExecutors(6);

        WorkerSlot slot1 = createSlot("node-A", 6700);
        WorkerSlot slot2 = createSlot("node-B", 6700);

        configureTopology(
                executors,
                2,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> executorCaptor =
                ArgumentCaptor.forClass(List.class);

        ArgumentCaptor<WorkerSlot> slotCaptor =
                ArgumentCaptor.forClass(WorkerSlot.class);

        verify(cluster, times(2)).assign(
                slotCaptor.capture(),
                eq(TOPOLOGY_ID),
                executorCaptor.capture());

        assertEquals(
                new HashSet<>(Arrays.asList(slot1, slot2)),
                new HashSet<>(slotCaptor.getAllValues()));

        List<List<ExecutorDetails>> assignments =
                executorCaptor.getAllValues();

        assertEquals(2, assignments.size());

        assertEquals(3, assignments.get(0).size());
        assertEquals(3, assignments.get(1).size());

        List<ExecutorDetails> allAssigned =
                assignments.stream()
                        .flatMap(List::stream)
                        .toList();

        assertEquals(
                executors,
                new HashSet<>(allAssigned));

        assertEquals(
                executors.size(),
                allAssigned.size());
    }

    @Test
    @DisplayName("Uses only requested number of workers")
    void testScheduleTopologiesWorkerLimit() {
        Set<ExecutorDetails> executors = createExecutors(8);

        List<WorkerSlot> slots = Arrays.asList(
                createSlot("node-A", 6700),
                createSlot("node-B", 6700),
                createSlot("node-C", 6700),
                createSlot("node-D", 6700));

        configureTopology(executors, 2, slots);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        ArgumentCaptor<WorkerSlot> slotCaptor =
                ArgumentCaptor.forClass(WorkerSlot.class);

        verify(cluster, times(2)).assign(
                slotCaptor.capture(),
                eq(TOPOLOGY_ID),
                anyList());

        assertEquals(
                2,
                new HashSet<>(
                        slotCaptor.getAllValues()).size());

        List<ExecutorDetails> assigned =
                captureAssignedExecutors();

        assertEquals(executors, new HashSet<>(assigned));
    }

    @Test
    @DisplayName("Limits workers to available slots")
    void testScheduleTopologiesMoreWorkersThanSlots() {
        Set<ExecutorDetails> executors = createExecutors(5);

        WorkerSlot slot1 = createSlot("node-A", 6700);
        WorkerSlot slot2 = createSlot("node-B", 6700);

        configureTopology(
                executors,
                10,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());

        List<ExecutorDetails> assigned =
                captureAssignedExecutors();

        assertEquals(executors, new HashSet<>(assigned));
        assertEquals(executors.size(), assigned.size());
    }

    @Test
    @DisplayName("Does not reassign already alive executors")
    void testScheduleTopologiesExistingAssignments() {
        WorkerSlot existingSlot =
                createSlot("node-A", 6700);

        WorkerSlot availableSlot =
                createSlot("node-B", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        Set<ExecutorDetails> allExecutors =
                new HashSet<>(Arrays.asList(
                        executor1,
                        executor2,
                        executor3));

        configureTopology(
                allExecutors,
                2,
                Collections.singletonList(availableSlot));

        SchedulerAssignment existingAssignment =
                mock(SchedulerAssignment.class);

        Map<ExecutorDetails, WorkerSlot> existingMapping =
                new HashMap<>();

        existingMapping.put(executor1, existingSlot);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existingAssignment);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(existingMapping);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, times(1)).assign(
                eq(availableSlot),
                eq(TOPOLOGY_ID),
                anyList());

        List<ExecutorDetails> assigned =
                captureAssignedExecutors();

        assertFalse(assigned.contains(executor1));

        assertEquals(
                new HashSet<>(Arrays.asList(
                        executor2,
                        executor3)),
                new HashSet<>(assigned));
    }

    @Test
    @DisplayName("Does not assign when existing workers satisfy requested count")
    void testScheduleTopologiesExistingWorkersSufficient() {
        WorkerSlot existingSlot =
                createSlot("node-A", 6700);

        WorkerSlot availableSlot =
                createSlot("node-B", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        configureTopology(
                new HashSet<>(Arrays.asList(
                        executor1,
                        executor2)),
                1,
                Collections.singletonList(availableSlot));

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        Map<ExecutorDetails, WorkerSlot> existingMapping =
                new HashMap<>();

        existingMapping.put(executor1, existingSlot);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(existingMapping);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Does not assign when all executors are already alive")
    void testScheduleTopologiesAllExecutorsAlive() {
        WorkerSlot existingSlot =
                createSlot("node-A", 6700);

        WorkerSlot availableSlot =
                createSlot("node-B", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        Set<ExecutorDetails> executors =
                new HashSet<>(Arrays.asList(
                        executor1,
                        executor2));

        configureTopology(
                executors,
                2,
                Collections.singletonList(availableSlot));

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        Map<ExecutorDetails, WorkerSlot> existingMapping =
                new HashMap<>();

        existingMapping.put(executor1, existingSlot);
        existingMapping.put(executor2, existingSlot);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(existingMapping);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("Schedules multiple registered topologies")
    void testScheduleMultipleTopologies() {
        TopologyDetails topology2 =
                mock(TopologyDetails.class);

        String topologyId2 = "topology-2";

        WorkerSlot slot1 =
                createSlot("node-A", 6700);

        WorkerSlot slot2 =
                createSlot("node-B", 6700);

        when(topology.getId()).thenReturn(TOPOLOGY_ID);
        when(topology.getName()).thenReturn("topology-one");
        when(topology.getExecutors())
                .thenReturn(createExecutors(2));
        when(topology.getNumWorkers()).thenReturn(1);

        when(topology2.getId()).thenReturn(topologyId2);
        when(topology2.getName()).thenReturn("topology-two");
        when(topology2.getExecutors())
                .thenReturn(createExecutors(3));
        when(topology2.getNumWorkers()).thenReturn(1);

        when(topologies.getById(TOPOLOGY_ID))
                .thenReturn(topology);

        when(topologies.getById(topologyId2))
                .thenReturn(topology2);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(
                        topology,
                        topology2));

        when(cluster.getAvailableSlots())
                .thenReturn(Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(topologyId2),
                anyList());
    }

    @Test
    @DisplayName("Propagates cluster assignment exceptions")
    void testScheduleTopologiesAssignmentException() {
        configureTopology(
                createExecutors(2),
                1,
                Collections.singletonList(
                        createSlot("node-A", 6700)));

        doThrow(new IllegalStateException(
                "Assignment failed"))
                .when(cluster)
                .assign(
                        any(WorkerSlot.class),
                        eq(TOPOLOGY_ID),
                        anyList());

        assertThrows(
                IllegalStateException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, cluster));
    }

    // ============================================================
    // TESTS FOR prepare()
    // ============================================================

    @Test
    @DisplayName("prepare accepts valid configuration")
    void testPrepareValidConfiguration() {
        Map<String, Object> conf = new HashMap<>();

        conf.put("test.key", "test.value");
        conf.put("workers", 3);

        StormMetricsRegistry registry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(
                () -> scheduler.prepare(conf, registry));

        verifyNoInteractions(registry);
    }

    @Test
    @DisplayName("prepare accepts null arguments")
    void testPrepareNullArguments() {
        assertDoesNotThrow(
                () -> scheduler.prepare(null, null));
    }

    @Test
    @DisplayName("prepare does not modify configuration")
    void testPrepareDoesNotModifyConfiguration() {
        Map<String, Object> conf = new HashMap<>();

        conf.put("key1", "value1");
        conf.put("key2", 10);

        Map<String, Object> original =
                new HashMap<>(conf);

        scheduler.prepare(conf, null);

        assertEquals(original, conf);
    }

    // ============================================================
    // TESTS FOR schedule()
    // ============================================================

    @Test
    @DisplayName("schedule delegates scheduling behavior")
    void testScheduleDelegation() {
        Set<ExecutorDetails> executors =
                createExecutors(3);

        WorkerSlot slot =
                createSlot("node-A", 6700);

        configureTopology(
                executors,
                1,
                Collections.singletonList(slot));

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(1)).assign(
                eq(slot),
                eq(TOPOLOGY_ID),
                anyList());

        List<ExecutorDetails> assigned =
                captureAssignedExecutors();

        assertEquals(
                executors,
                new HashSet<>(assigned));
    }

    @Test
    @DisplayName("schedule accepts null topologies")
    void testScheduleNullTopologies() {
        assertDoesNotThrow(
                () -> scheduler.schedule(null, cluster));

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("schedule accepts null cluster")
    void testScheduleNullCluster() {
        assertDoesNotThrow(
                () -> scheduler.schedule(topologies, null));

        verifyNoInteractions(topologies);
    }

    @Test
    @DisplayName("schedule does not assign without available slots")
    void testScheduleNoAvailableSlots() {
        configureTopology(
                createExecutors(3),
                2,
                Collections.emptyList());

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule propagates collaborator exceptions")
    void testScheduleExceptionPropagation() {
        when(cluster.needsSchedulingTopologies())
                .thenThrow(new IllegalStateException(
                        "Scheduling unavailable"));

        assertThrows(
                IllegalStateException.class,
                () -> scheduler.schedule(
                        topologies, cluster));
    }

    // ============================================================
    // TESTS FOR config()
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
    @DisplayName("config returns an immutable empty map")
    void testConfigImmutableMap() {
        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertThrows(
                UnsupportedOperationException.class,
                () -> result.put(
                        "test",
                        Collections.singletonMap(
                                "value", 1.0)));
    }

    @Test
    @DisplayName("config returns empty map on repeated calls")
    void testConfigRepeatedCalls() {
        Map<String, Map<String, Double>> first =
                scheduler.config();

        Map<String, Map<String, Double>> second =
                scheduler.config();

        assertNotNull(first);
        assertNotNull(second);

        assertEquals(first, second);

        assertTrue(first.isEmpty());
        assertTrue(second.isEmpty());
    }
}
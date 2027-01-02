package org.apache.storm.scheduler.evenscheduler.llm.c4.guided;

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
import java.util.stream.Collectors;

import org.apache.storm.metric.StormMetricsRegistry;
import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class EvenSchedulerC4LLMGuidedTest {

    private EvenScheduler scheduler;
    private Cluster cluster;
    private Topologies topologies;
    private TopologyDetails topology;

    private static final String TOPOLOGY_ID = "topology-1";
    private static final String TOPOLOGY_NAME = "TestTopology";

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();

        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
        topology = mock(TopologyDetails.class);

        when(topology.getId()).thenReturn(TOPOLOGY_ID);
        when(topology.getName()).thenReturn(TOPOLOGY_NAME);
    }

    /**
     * Creates a worker slot.
     */
    private WorkerSlot createSlot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    /**
     * Creates an executor.
     */
    private ExecutorDetails createExecutor(int start, int end) {
        return new ExecutorDetails(start, end);
    }

    /**
     * Configures a topology requiring scheduling.
     */
    private void configureTopology(
            int workers,
            Set<ExecutorDetails> executors,
            List<WorkerSlot> availableSlots) {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));

        when(topology.getNumWorkers()).thenReturn(workers);
        when(topology.getExecutors()).thenReturn(executors);

        when(cluster.getAvailableSlots()).thenReturn(availableSlots);
    }

    /**
     * Captures all executor-to-slot assignments made by the scheduler.
     */
    private Map<ExecutorDetails, WorkerSlot> captureAssignments(
            int expectedCalls) {

        ArgumentCaptor<WorkerSlot> slotCaptor =
                ArgumentCaptor.forClass(WorkerSlot.class);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> executorCaptor =
                ArgumentCaptor.forClass((Class) List.class);

        verify(cluster, times(expectedCalls)).assign(
                slotCaptor.capture(),
                eq(TOPOLOGY_ID),
                executorCaptor.capture());

        Map<ExecutorDetails, WorkerSlot> result = new HashMap<>();

        for (int i = 0; i < expectedCalls; i++) {
            WorkerSlot slot = slotCaptor.getAllValues().get(i);

            List<ExecutorDetails> executors =
                    executorCaptor.getAllValues().get(i);

            for (ExecutorDetails executor : executors) {
                assertFalse(
                        result.containsKey(executor),
                        "An executor must not be assigned twice");

                result.put(executor, slot);
            }
        }

        return result;
    }

    // ============================================================
    // METHOD 1: sortSlots
    // ============================================================

    @Test
    @DisplayName("sortSlots: null input returns null")
    void testSortSlotsWithNullInput() {

        List<WorkerSlot> result = EvenScheduler.sortSlots(null);

        assertNull(result);
    }

    @Test
    @DisplayName("sortSlots: empty list returns null")
    void testSortSlotsWithEmptyList() {

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Collections.emptyList());

        assertNull(result);
    }

    @Test
    @DisplayName("sortSlots: single slot is preserved")
    void testSortSlotsWithSingleSlot() {

        WorkerSlot slot = createSlot("node1", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(
                        Collections.singletonList(slot));

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(slot, result.get(0));
    }

    @Test
    @DisplayName("sortSlots: slots on one node are ordered by port")
    void testSortSlotsSingleNodePortOrdering() {

        WorkerSlot slot1 = createSlot("node1", 6702);
        WorkerSlot slot2 = createSlot("node1", 6700);
        WorkerSlot slot3 = createSlot("node1", 6701);

        List<WorkerSlot> input =
                Arrays.asList(slot1, slot2, slot3);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);

        assertEquals(
                Arrays.asList(slot2, slot3, slot1),
                result);
    }

    @Test
    @DisplayName("sortSlots: nodes with equal slot counts are interleaved")
    void testSortSlotsEqualNodeCounts() {

        WorkerSlot a1 = createSlot("nodeA", 6700);
        WorkerSlot a2 = createSlot("nodeA", 6701);

        WorkerSlot b1 = createSlot("nodeB", 6700);
        WorkerSlot b2 = createSlot("nodeB", 6701);

        List<WorkerSlot> input =
                Arrays.asList(b2, a2, b1, a1);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(
                Arrays.asList(a1, b1, a2, b2),
                result);
    }

    @Test
    @DisplayName("sortSlots: node with more slots is prioritized")
    void testSortSlotsUnequalNodeCounts() {

        WorkerSlot a1 = createSlot("nodeA", 6700);
        WorkerSlot a2 = createSlot("nodeA", 6701);
        WorkerSlot a3 = createSlot("nodeA", 6702);

        WorkerSlot b1 = createSlot("nodeB", 6700);

        List<WorkerSlot> input =
                Arrays.asList(b1, a3, a1, a2);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(a1, result.get(0));

        assertEquals(
                new HashSet<>(input),
                new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots: all input slots are preserved")
    void testSortSlotsPreservesAllSlots() {

        List<WorkerSlot> input = Arrays.asList(
                createSlot("node1", 6700),
                createSlot("node1", 6701),
                createSlot("node2", 6700),
                createSlot("node3", 6700),
                createSlot("node3", 6701));

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(input.size(), result.size());

        assertEquals(
                new HashSet<>(input),
                new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots: original input list is not modified")
    void testSortSlotsDoesNotModifyInput() {

        List<WorkerSlot> input = new ArrayList<>(
                Arrays.asList(
                        createSlot("node2", 6701),
                        createSlot("node1", 6702),
                        createSlot("node1", 6700)));

        List<WorkerSlot> original =
                new ArrayList<>(input);

        EvenScheduler.sortSlots(input);

        assertEquals(original, input);
    }

    @Test
    @DisplayName("sortSlots: null element throws NullPointerException")
    void testSortSlotsWithNullElement() {

        List<WorkerSlot> input = new ArrayList<>();
        input.add(createSlot("node1", 6700));
        input.add(null);

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.sortSlots(input));
    }

    @Test
    @DisplayName("sortSlots: duplicate slots are preserved")
    void testSortSlotsWithDuplicateSlots() {

        WorkerSlot slot = createSlot("node1", 6700);

        List<WorkerSlot> input =
                Arrays.asList(slot, slot);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(2, result.size());
        assertEquals(slot, result.get(0));
        assertEquals(slot, result.get(1));
    }

    // ============================================================
    // METHOD 2: getAliveAssignedWorkerSlotExecutors
    // ============================================================

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors: existing assignment")
    void testGetAliveAssignedWorkerSlotExecutors() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        Map<ExecutorDetails, WorkerSlot> executorToSlot =
                new HashMap<>();

        executorToSlot.put(executor1, slot1);
        executorToSlot.put(executor2, slot1);
        executorToSlot.put(executor3, slot2);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(executorToSlot);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID);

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
    @DisplayName("getAliveAssignedWorkerSlotExecutors: no assignment")
    void testGetAliveAssignedWorkerSlotExecutorsNoAssignment() {

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors: empty assignment")
    void testGetAliveAssignedWorkerSlotExecutorsEmptyAssignment() {

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors: one executor")
    void testGetAliveAssignedWorkerSlotExecutorsSingleExecutor() {

        WorkerSlot slot = createSlot("node1", 6700);
        ExecutorDetails executor = createExecutor(1, 1);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(Collections.singletonMap(executor, slot));

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        TOPOLOGY_ID);

        assertEquals(1, result.size());
        assertEquals(
                Collections.singletonList(executor),
                result.get(slot));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors: empty topology ID")
    void testGetAliveAssignedWorkerSlotExecutorsEmptyTopologyId() {

        when(cluster.getAssignmentById(""))
                .thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster,
                        "");

        assertNotNull(result);
        assertTrue(result.isEmpty());

        verify(cluster).getAssignmentById("");
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors: null cluster")
    void testGetAliveAssignedWorkerSlotExecutorsNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        null,
                        TOPOLOGY_ID));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors: cluster exception")
    void testGetAliveAssignedWorkerSlotExecutorsClusterException() {

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenThrow(new IllegalStateException(
                        "Assignment lookup failed"));

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> EvenScheduler
                                .getAliveAssignedWorkerSlotExecutors(
                                        cluster,
                                        TOPOLOGY_ID));

        assertEquals(
                "Assignment lookup failed",
                exception.getMessage());
    }

    // ============================================================
    // METHOD 3: scheduleTopologiesEvenly
    // ============================================================

    @Test
    @DisplayName("scheduleTopologiesEvenly: one executor and one slot")
    void testScheduleTopologiesEvenlySingleExecutor() {

        WorkerSlot slot = createSlot("node1", 6700);
        ExecutorDetails executor = createExecutor(1, 1);

        configureTopology(
                1,
                Collections.singleton(executor),
                Collections.singletonList(slot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster).assign(
                eq(slot),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(executor)));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: multiple executors")
    void testScheduleTopologiesEvenlyMultipleExecutors() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);
        ExecutorDetails executor4 = createExecutor(4, 4);

        Set<ExecutorDetails> executors = new HashSet<>(
                Arrays.asList(
                        executor1,
                        executor2,
                        executor3,
                        executor4));

        configureTopology(
                2,
                executors,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(2);

        assertEquals(4, assignments.size());
        assertEquals(executors, assignments.keySet());

        assertEquals(slot1, assignments.get(executor1));
        assertEquals(slot2, assignments.get(executor2));
        assertEquals(slot1, assignments.get(executor3));
        assertEquals(slot2, assignments.get(executor4));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: round-robin distribution")
    void testScheduleTopologiesEvenlyRoundRobin() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);
        WorkerSlot slot3 = createSlot("node3", 6700);

        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 9; i++) {
            executors.add(createExecutor(i, i));
        }

        configureTopology(
                3,
                executors,
                Arrays.asList(slot1, slot2, slot3));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(3);

        assertEquals(9, assignments.size());

        Map<WorkerSlot, Long> counts =
                assignments.values().stream()
                        .collect(Collectors.groupingBy(
                                slot -> slot,
                                Collectors.counting()));

        assertEquals(Long.valueOf(3), counts.get(slot1));
        assertEquals(Long.valueOf(3), counts.get(slot2));
        assertEquals(Long.valueOf(3), counts.get(slot3));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: uneven executor distribution")
    void testScheduleTopologiesEvenlyUnevenDistribution() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 5; i++) {
            executors.add(createExecutor(i, i));
        }

        configureTopology(
                2,
                executors,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(2);

        assertEquals(5, assignments.size());

        long count1 = assignments.values().stream()
                .filter(slot1::equals)
                .count();

        long count2 = assignments.values().stream()
                .filter(slot2::equals)
                .count();

        assertEquals(3, count1);
        assertEquals(2, count2);
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: no available slots")
    void testScheduleTopologiesEvenlyNoAvailableSlots() {

        ExecutorDetails executor = createExecutor(1, 1);

        configureTopology(
                1,
                Collections.singleton(executor),
                Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: no scheduling required")
    void testScheduleTopologiesEvenlyNoTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());

        verify(cluster, never()).getAvailableSlots();
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: empty executor set")
    void testScheduleTopologiesEvenlyEmptyExecutors() {

        WorkerSlot slot = createSlot("node1", 6700);

        configureTopology(
                1,
                Collections.emptySet(),
                Collections.singletonList(slot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: more workers requested than slots")
    void testScheduleTopologiesEvenlyMoreWorkersThanSlots() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        Set<ExecutorDetails> executors = new HashSet<>(
                Arrays.asList(
                        createExecutor(1, 1),
                        createExecutor(2, 2),
                        createExecutor(3, 3),
                        createExecutor(4, 4)));

        configureTopology(
                10,
                executors,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(2);

        assertEquals(4, assignments.size());
        assertEquals(executors, assignments.keySet());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: requested workers limit slots")
    void testScheduleTopologiesEvenlyWorkerLimit() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);
        WorkerSlot slot3 = createSlot("node3", 6700);

        Set<ExecutorDetails> executors = new HashSet<>(
                Arrays.asList(
                        createExecutor(1, 1),
                        createExecutor(2, 2),
                        createExecutor(3, 3)));

        configureTopology(
                1,
                executors,
                Arrays.asList(slot1, slot2, slot3));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(1);

        assertEquals(3, assignments.size());

        assertEquals(
                Collections.singleton(slot1),
                new HashSet<>(assignments.values()));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: existing assignments preserved")
    void testScheduleTopologiesEvenlyExistingAssignments() {

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot newSlot = createSlot("node2", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);
        ExecutorDetails executor3 = createExecutor(3, 3);

        Set<ExecutorDetails> allExecutors = new HashSet<>(
                Arrays.asList(
                        executor1,
                        executor2,
                        executor3));

        Map<ExecutorDetails, WorkerSlot> existing =
                Collections.singletonMap(
                        executor1,
                        existingSlot);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(existing);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        configureTopology(
                2,
                allExecutors,
                Collections.singletonList(newSlot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(1);

        assertEquals(2, assignments.size());

        assertFalse(assignments.containsKey(executor1));
        assertEquals(newSlot, assignments.get(executor2));
        assertEquals(newSlot, assignments.get(executor3));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: all executors already assigned")
    void testScheduleTopologiesEvenlyAllExecutorsAssigned() {

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot availableSlot = createSlot("node2", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(executor1, existingSlot);
        existing.put(executor2, existingSlot);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(existing);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        configureTopology(
                2,
                new HashSet<>(
                        Arrays.asList(executor1, executor2)),
                Collections.singletonList(availableSlot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: no additional slots needed")
    void testScheduleTopologiesEvenlyNoAdditionalSlotsNeeded() {

        WorkerSlot existingSlot = createSlot("node1", 6700);
        WorkerSlot availableSlot = createSlot("node2", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(assignment.getExecutorToSlot())
                .thenReturn(
                        Collections.singletonMap(
                                executor1,
                                existingSlot));

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment);

        configureTopology(
                1,
                new HashSet<>(
                        Arrays.asList(executor1, executor2)),
                Collections.singletonList(availableSlot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: zero requested workers")
    void testScheduleTopologiesEvenlyZeroWorkers() {

        WorkerSlot slot = createSlot("node1", 6700);

        configureTopology(
                0,
                Collections.singleton(createExecutor(1, 1)),
                Collections.singletonList(slot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: multiple topologies")
    void testScheduleTopologiesEvenlyMultipleTopologies() {

        TopologyDetails topology2 =
                mock(TopologyDetails.class);

        String topologyId2 = "topology-2";

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        ExecutorDetails executor1 = createExecutor(1, 1);
        ExecutorDetails executor2 = createExecutor(2, 2);

        when(topology2.getId()).thenReturn(topologyId2);
        when(topology2.getName()).thenReturn("Topology2");
        when(topology2.getNumWorkers()).thenReturn(1);

        when(topology2.getExecutors())
                .thenReturn(Collections.singleton(executor2));

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(topology, topology2));

        when(topology.getNumWorkers()).thenReturn(1);

        when(topology.getExecutors())
                .thenReturn(Collections.singleton(executor1));

        when(cluster.getAvailableSlots())
                .thenReturn(
                        Collections.singletonList(slot1),
                        Collections.singletonList(slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies,
                cluster);

        verify(cluster).assign(
                eq(slot1),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(executor1)));

        verify(cluster).assign(
                eq(slot2),
                eq(topologyId2),
                eq(Collections.singletonList(executor2)));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: null cluster")
    void testScheduleTopologiesEvenlyNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies,
                        null));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: assignment exception propagates")
    void testScheduleTopologiesEvenlyAssignmentException() {

        WorkerSlot slot = createSlot("node1", 6700);
        ExecutorDetails executor = createExecutor(1, 1);

        configureTopology(
                1,
                Collections.singleton(executor),
                Collections.singletonList(slot));

        doThrow(new IllegalStateException("Assignment failed"))
                .when(cluster)
                .assign(
                        eq(slot),
                        eq(TOPOLOGY_ID),
                        anyList());

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> EvenScheduler.scheduleTopologiesEvenly(
                                topologies,
                                cluster));

        assertEquals(
                "Assignment failed",
                exception.getMessage());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly: available slots exception")
    void testScheduleTopologiesEvenlyAvailableSlotsException() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));

        when(cluster.getAvailableSlots())
                .thenThrow(
                        new IllegalStateException(
                                "Unable to retrieve slots"));

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> EvenScheduler.scheduleTopologiesEvenly(
                                topologies,
                                cluster));

        assertEquals(
                "Unable to retrieve slots",
                exception.getMessage());
    }

    // ============================================================
    // METHOD 4: prepare
    // ============================================================

    @Test
    @DisplayName("prepare: valid configuration")
    void testPrepareWithValidConfiguration() {

        Map<String, Object> conf = new HashMap<>();
        conf.put("test.key", "test.value");

        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(
                () -> scheduler.prepare(conf, metricsRegistry));
    }

    @Test
    @DisplayName("prepare: empty configuration")
    void testPrepareWithEmptyConfiguration() {

        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(
                () -> scheduler.prepare(
                        Collections.emptyMap(),
                        metricsRegistry));
    }

    @Test
    @DisplayName("prepare: null configuration")
    void testPrepareWithNullConfiguration() {

        StormMetricsRegistry metricsRegistry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(
                () -> scheduler.prepare(null, metricsRegistry));
    }

    @Test
    @DisplayName("prepare: null metrics registry")
    void testPrepareWithNullMetricsRegistry() {

        Map<String, Object> conf = new HashMap<>();

        assertDoesNotThrow(
                () -> scheduler.prepare(conf, null));
    }

    @Test
    @DisplayName("prepare: both arguments null")
    void testPrepareWithBothArgumentsNull() {

        assertDoesNotThrow(
                () -> scheduler.prepare(null, null));
    }

    @Test
    @DisplayName("prepare: configuration remains unchanged")
    void testPrepareDoesNotModifyConfiguration() {

        Map<String, Object> conf = new HashMap<>();
        conf.put("key1", "value1");
        conf.put("key2", 100);

        Map<String, Object> original =
                new HashMap<>(conf);

        scheduler.prepare(conf, null);

        assertEquals(original, conf);
    }

    // ============================================================
    // METHOD 5: schedule
    // ============================================================

    @Test
    @DisplayName("schedule: delegates scheduling")
    void testScheduleDelegatesToSchedulingLogic() {

        WorkerSlot slot = createSlot("node1", 6700);
        ExecutorDetails executor = createExecutor(1, 1);

        configureTopology(
                1,
                Collections.singleton(executor),
                Collections.singletonList(slot));

        scheduler.schedule(topologies, cluster);

        verify(cluster).needsSchedulingTopologies();

        verify(cluster).assign(
                eq(slot),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(executor)));
    }

    @Test
    @DisplayName("schedule: no topologies requiring scheduling")
    void testScheduleNoTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        assertDoesNotThrow(
                () -> scheduler.schedule(topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("schedule: null topologies argument")
    void testScheduleWithNullTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        assertDoesNotThrow(
                () -> scheduler.schedule(null, cluster));

        verify(cluster).needsSchedulingTopologies();
    }

    @Test
    @DisplayName("schedule: null cluster")
    void testScheduleWithNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> scheduler.schedule(topologies, null));
    }

    @Test
    @DisplayName("schedule: propagates cluster exception")
    void testSchedulePropagatesClusterException() {

        when(cluster.needsSchedulingTopologies())
                .thenThrow(
                        new IllegalStateException(
                                "Cluster unavailable"));

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> scheduler.schedule(
                                topologies,
                                cluster));

        assertEquals(
                "Cluster unavailable",
                exception.getMessage());
    }

    @Test
    @DisplayName("schedule: multiple executors assigned correctly")
    void testScheduleMultipleExecutors() {

        WorkerSlot slot1 = createSlot("node1", 6700);
        WorkerSlot slot2 = createSlot("node2", 6700);

        Set<ExecutorDetails> executors = new HashSet<>(
                Arrays.asList(
                        createExecutor(1, 1),
                        createExecutor(2, 2),
                        createExecutor(3, 3),
                        createExecutor(4, 4)));

        configureTopology(
                2,
                executors,
                Arrays.asList(slot1, slot2));

        scheduler.schedule(topologies, cluster);

        Map<ExecutorDetails, WorkerSlot> assignments =
                captureAssignments(2);

        assertEquals(4, assignments.size());
        assertEquals(executors, assignments.keySet());
    }

    // ============================================================
    // METHOD 6: config
    // ============================================================

    @Test
    @DisplayName("config: returns non-null map")
    void testConfigReturnsNonNullMap() {

        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertNotNull(result);
    }

    @Test
    @DisplayName("config: returns empty map")
    void testConfigReturnsEmptyMap() {

        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("config: returns immutable map")
    void testConfigReturnsImmutableMap() {

        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertThrows(
                UnsupportedOperationException.class,
                () -> result.put(
                        "test",
                        Collections.singletonMap("value", 1.0)));
    }

    @Test
    @DisplayName("config: repeated calls remain empty")
    void testConfigRepeatedCalls() {

        Map<String, Map<String, Double>> first =
                scheduler.config();

        Map<String, Map<String, Double>> second =
                scheduler.config();

        assertNotNull(first);
        assertNotNull(second);

        assertTrue(first.isEmpty());
        assertTrue(second.isEmpty());

        assertEquals(first, second);
    }

    @Test
    @DisplayName("config: independent scheduler instances")
    void testConfigAcrossSchedulerInstances() {

        EvenScheduler scheduler1 = new EvenScheduler();
        EvenScheduler scheduler2 = new EvenScheduler();

        assertEquals(
                scheduler1.config(),
                scheduler2.config());

        assertTrue(scheduler1.config().isEmpty());
        assertTrue(scheduler2.config().isEmpty());
    }
}

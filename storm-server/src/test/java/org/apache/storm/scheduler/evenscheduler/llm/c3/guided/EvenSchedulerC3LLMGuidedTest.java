package org.apache.storm.scheduler.evenscheduler.llm.c3.guided;

import org.apache.storm.metric.StormMetricsRegistry;

import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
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

public class EvenSchedulerC3LLMGuidedTest {

    private EvenScheduler scheduler;
    private Cluster cluster;
    private Topologies topologies;
    private StormMetricsRegistry metricsRegistry;

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
        metricsRegistry = mock(StormMetricsRegistry.class);
    }

    // ============================================================
    // TEST UTILITIES
    // ============================================================

    private WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private ExecutorDetails executor(int startTask, int endTask) {
        return new ExecutorDetails(startTask, endTask);
    }

    private TopologyDetails createTopology(
            String topologyId,
            int numWorkers,
            ExecutorDetails... executors) {

        TopologyDetails topology = mock(TopologyDetails.class);

        when(topology.getId()).thenReturn(topologyId);
        when(topology.getNumWorkers()).thenReturn(numWorkers);
        when(topology.getExecutors())
                .thenReturn(new HashSet<>(Arrays.asList(executors)));

        return topology;
    }

    private void configureCluster(
            TopologyDetails topology,
            List<WorkerSlot> availableSlots) {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));

        when(cluster.getAvailableSlots())
                .thenReturn(availableSlots);

        when(cluster.getAssignmentById(topology.getId()))
                .thenReturn(null);
    }

    private Map<WorkerSlot, List<ExecutorDetails>> captureAssignments(
            String topologyId) {

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<ExecutorDetails>> executorCaptor =
                ArgumentCaptor.forClass(Collection.class);

        ArgumentCaptor<WorkerSlot> slotCaptor =
                ArgumentCaptor.forClass(WorkerSlot.class);

        verify(cluster, atLeastOnce()).assign(
                slotCaptor.capture(),
                eq(topologyId),
                executorCaptor.capture());

        Map<WorkerSlot, List<ExecutorDetails>> result =
                new HashMap<>();

        List<WorkerSlot> slots = slotCaptor.getAllValues();

        List<Collection<ExecutorDetails>> executorCollections =
                executorCaptor.getAllValues();

        for (int i = 0; i < slots.size(); i++) {
            result.put(
                    slots.get(i),
                    new ArrayList<>(executorCollections.get(i)));
        }

        return result;
    }

    private Set<ExecutorDetails> flattenExecutors(
            Map<WorkerSlot, List<ExecutorDetails>> assignments) {

        return assignments.values()
                .stream()
                .flatMap(Collection::stream)
                .collect(Collectors.toSet());
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS FOR sortSlots()
    // ============================================================

    @Test
    @DisplayName("sortSlots: single slot is preserved")
    void testSortSlotsSingleSlot() {

        WorkerSlot workerSlot = slot("node1", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Collections.singletonList(workerSlot));

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(workerSlot, result.get(0));
    }

    @Test
    @DisplayName("sortSlots: ports are sorted in ascending order")
    void testSortSlotsPortsAscending() {

        WorkerSlot slot1 = slot("node1", 6702);
        WorkerSlot slot2 = slot("node1", 6700);
        WorkerSlot slot3 = slot("node1", 6701);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(slot1, slot2, slot3));

        assertNotNull(result);
        assertEquals(3, result.size());

        assertEquals(6700, result.get(0).getPort());
        assertEquals(6701, result.get(1).getPort());
        assertEquals(6702, result.get(2).getPort());
    }

    @Test
    @DisplayName("sortSlots: slots are interleaved across nodes")
    void testSortSlotsInterleaving() {

        List<WorkerSlot> slots = Arrays.asList(
                slot("node1", 6700),
                slot("node1", 6701),
                slot("node2", 6700),
                slot("node2", 6701));

        List<WorkerSlot> result = EvenScheduler.sortSlots(slots);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(new HashSet<>(slots), new HashSet<>(result));

        assertNotEquals(
                result.get(0).getNodeId(),
                result.get(1).getNodeId());

        assertNotEquals(
                result.get(2).getNodeId(),
                result.get(3).getNodeId());
    }

    @Test
    @DisplayName("sortSlots: larger node groups are prioritized")
    void testSortSlotsLargerGroupsFirst() {

        List<WorkerSlot> slots = Arrays.asList(
                slot("nodeB", 6700),
                slot("nodeA", 6702),
                slot("nodeA", 6700),
                slot("nodeA", 6701));

        List<WorkerSlot> result = EvenScheduler.sortSlots(slots);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals("nodeA", result.get(0).getNodeId());

        assertEquals(new HashSet<>(slots), new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots: original input list remains unchanged")
    void testSortSlotsDoesNotModifyInput() {

        List<WorkerSlot> slots = new ArrayList<>(Arrays.asList(
                slot("node1", 6702),
                slot("node1", 6700),
                slot("node2", 6701)));

        List<WorkerSlot> original = new ArrayList<>(slots);

        EvenScheduler.sortSlots(slots);

        assertEquals(original, slots);
    }

    // ============================================================
    // EXPERT 2: EDGE CASES FOR sortSlots()
    // ============================================================

    @Test
    @DisplayName("sortSlots: null input returns null")
    void testSortSlotsNullInput() {

        assertNull(EvenScheduler.sortSlots(null));
    }

    @Test
    @DisplayName("sortSlots: empty input returns null")
    void testSortSlotsEmptyInput() {

        assertNull(
                EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    @DisplayName("sortSlots: duplicate slots are preserved")
    void testSortSlotsDuplicateSlots() {

        WorkerSlot workerSlot = slot("node1", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(workerSlot, workerSlot));

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(workerSlot, result.get(0));
        assertEquals(workerSlot, result.get(1));
    }

    @Test
    @DisplayName("sortSlots: negative port values are ordered")
    void testSortSlotsNegativePorts() {

        List<WorkerSlot> result = EvenScheduler.sortSlots(
                Arrays.asList(
                        slot("node1", 6700),
                        slot("node1", -1)));

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(-1, result.get(0).getPort());
        assertEquals(6700, result.get(1).getPort());
    }

    // ============================================================
    // EXPERT 3: ERROR SCENARIOS FOR sortSlots()
    // ============================================================

    @Test
    @DisplayName("sortSlots: null slot causes NullPointerException")
    void testSortSlotsNullElement() {

        List<WorkerSlot> slots = new ArrayList<>();
        slots.add(slot("node1", 6700));
        slots.add(null);

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.sortSlots(slots));
    }

    @Test
    @DisplayName("sortSlots: null node identifier causes exception")
    void testSortSlotsNullNodeId() {

        WorkerSlot invalidSlot = mock(WorkerSlot.class);

        when(invalidSlot.getNodeId()).thenReturn(null);

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.sortSlots(
                        Collections.singletonList(invalidSlot)));
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS FOR
    // getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Test
    @DisplayName("Existing assignment is reversed correctly")
    void testGetAliveAssignedWorkerSlotExecutorsBasic() {

        WorkerSlot workerSlot = slot("node1", 6700);

        ExecutorDetails executor1 = executor(1, 1);
        ExecutorDetails executor2 = executor(2, 2);

        Map<ExecutorDetails, WorkerSlot> executorToSlot =
                new HashMap<>();

        executorToSlot.put(executor1, workerSlot);
        executorToSlot.put(executor2, workerSlot);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById("topology1"))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(executorToSlot);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology1");

        assertNotNull(result);
        assertEquals(1, result.size());

        assertTrue(result.containsKey(workerSlot));

        assertEquals(
                new HashSet<>(Arrays.asList(executor1, executor2)),
                new HashSet<>(result.get(workerSlot)));
    }

    @Test
    @DisplayName("Assignments on different slots remain separate")
    void testGetAliveAssignedMultipleSlots() {

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6701);

        ExecutorDetails executor1 = executor(1, 1);
        ExecutorDetails executor2 = executor(2, 2);

        Map<ExecutorDetails, WorkerSlot> executorToSlot =
                new HashMap<>();

        executorToSlot.put(executor1, slot1);
        executorToSlot.put(executor2, slot2);

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById("topology1"))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(executorToSlot);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology1");

        assertEquals(2, result.size());

        assertEquals(
                Collections.singleton(executor1),
                new HashSet<>(result.get(slot1)));

        assertEquals(
                Collections.singleton(executor2),
                new HashSet<>(result.get(slot2)));
    }

    // ============================================================
    // EXPERT 2: EDGE CASES FOR
    // getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Test
    @DisplayName("Empty existing assignment produces empty result")
    void testGetAliveAssignedEmptyAssignment() {

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById("topology1"))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology1");

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("Missing assignment produces empty result")
    void testGetAliveAssignedNoAssignment() {

        when(cluster.getAssignmentById("topology1"))
                .thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, "topology1");

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // ============================================================
    // EXPERT 3: ERROR SCENARIOS FOR
    // getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Test
    @DisplayName("Null cluster causes NullPointerException")
    void testGetAliveAssignedNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler
                        .getAliveAssignedWorkerSlotExecutors(
                                null, "topology1"));
    }

    @Test
    @DisplayName("Null topology ID is passed to cluster")
    void testGetAliveAssignedNullTopologyId() {

        when(cluster.getAssignmentById(null))
                .thenReturn(null);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, null);

        assertNotNull(result);
        assertTrue(result.isEmpty());

        verify(cluster).getAssignmentById(null);
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS FOR
    // scheduleTopologiesEvenly()
    // ============================================================

    @Test
    @DisplayName("Single executor is assigned to available slot")
    void testScheduleTopologiesEvenlySingleExecutor() {

        ExecutorDetails executor1 = executor(1, 1);

        WorkerSlot workerSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, executor1);

        configureCluster(
                topology,
                Collections.singletonList(workerSlot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster).assign(
                eq(workerSlot),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 1
                                && executors.contains(executor1)));
    }

    @Test
    @DisplayName("Executors are distributed across worker slots")
    void testScheduleTopologiesEvenlyMultipleExecutors() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);

        TopologyDetails topology =
                createTopology("topology1", 2, e1, e2, e3, e4);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(2, assignments.size());

        assertEquals(
                new HashSet<>(Arrays.asList(e1, e2, e3, e4)),
                flattenExecutors(assignments));

        assertEquals(2, assignments.get(slot1).size());
        assertEquals(2, assignments.get(slot2).size());
    }

    @Test
    @DisplayName("Round-robin distribution follows executor start task")
    void testScheduleTopologiesEvenlyRoundRobin() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);
        ExecutorDetails e5 = executor(5, 5);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);

        TopologyDetails topology =
                createTopology(
                        "topology1", 2, e5, e3, e1, e4, e2);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(2, assignments.size());

        assertEquals(
                new HashSet<>(Arrays.asList(e1, e3, e5)),
                new HashSet<>(assignments.get(slot1)));

        assertEquals(
                new HashSet<>(Arrays.asList(e2, e4)),
                new HashSet<>(assignments.get(slot2)));
    }

    @Test
    @DisplayName("Worker count limits number of assigned slots")
    void testScheduleTopologiesEvenlyWorkerLimit() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);
        WorkerSlot slot3 = slot("node3", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, e1, e2);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2, slot3));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(1, assignments.size());

        assertEquals(
                new HashSet<>(Arrays.asList(e1, e2)),
                flattenExecutors(assignments));
    }

    // ============================================================
    // EXPERT 2: EDGE CASES FOR
    // scheduleTopologiesEvenly()
    // ============================================================

    @Test
    @DisplayName("No available slots results in no assignments")
    void testScheduleTopologiesEvenlyNoAvailableSlots() {

        ExecutorDetails e1 = executor(1, 1);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(
                topology,
                Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("Zero workers results in no assignments")
    void testScheduleTopologiesEvenlyZeroWorkers() {

        ExecutorDetails e1 = executor(1, 1);

        TopologyDetails topology =
                createTopology("topology1", 0, e1);

        configureCluster(
                topology,
                Collections.singletonList(
                        slot("node1", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("Negative worker count results in no assignments")
    void testScheduleTopologiesEvenlyNegativeWorkers() {

        ExecutorDetails e1 = executor(1, 1);

        TopologyDetails topology =
                createTopology("topology1", -1, e1);

        configureCluster(
                topology,
                Collections.singletonList(
                        slot("node1", 6700)));

        assertDoesNotThrow(
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, cluster));

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("Empty executor set produces no assignments")
    void testScheduleTopologiesEvenlyNoExecutors() {

        TopologyDetails topology =
                createTopology("topology1", 1);

        configureCluster(
                topology,
                Collections.singletonList(
                        slot("node1", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("No topologies requiring scheduling performs no work")
    void testScheduleTopologiesEvenlyNoTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());

        verify(cluster, never()).getAvailableSlots();
    }

    @Test
    @DisplayName("Insufficient slots still assigns all executors")
    void testScheduleTopologiesEvenlyInsufficientSlots() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot workerSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 5, e1, e2, e3);

        configureCluster(
                topology,
                Collections.singletonList(workerSlot));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster).assign(
                eq(workerSlot),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 3
                                && executors.contains(e1)
                                && executors.contains(e2)
                                && executors.contains(e3)));
    }

    @Test
    @DisplayName("Already assigned executors are not reassigned")
    void testScheduleTopologiesEvenlyExistingAssignment() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot existingSlot = slot("node1", 6700);
        WorkerSlot availableSlot = slot("node2", 6700);

        TopologyDetails topology =
                createTopology("topology1", 2, e1, e2, e3);

        configureCluster(
                topology,
                Collections.singletonList(availableSlot));

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(e1, existingSlot);

        when(cluster.getAssignmentById("topology1"))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(existing);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster).assign(
                eq(availableSlot),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 2
                                && executors.contains(e2)
                                && executors.contains(e3)
                                && !executors.contains(e1)));
    }

    @Test
    @DisplayName("Existing assignments are preserved when no new slots exist")
    void testScheduleTopologiesEvenlyNoNewSlots() {

        ExecutorDetails e1 = executor(1, 1);

        WorkerSlot existingSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(
                topology,
                Collections.emptyList());

        SchedulerAssignment assignment =
                mock(SchedulerAssignment.class);

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(e1, existingSlot);

        when(cluster.getAssignmentById("topology1"))
                .thenReturn(assignment);

        when(assignment.getExecutorToSlot())
                .thenReturn(existing);

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("Multiple topologies are scheduled independently")
    void testScheduleTopologiesEvenlyMultipleTopologies() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);

        TopologyDetails topology1 =
                createTopology("topology1", 1, e1);

        TopologyDetails topology2 =
                createTopology("topology2", 1, e2);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(topology1, topology2));

        when(cluster.getAvailableSlots())
                .thenReturn(
                        Collections.singletonList(slot1),
                        Collections.singletonList(slot2));

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster).assign(
                eq(slot1),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 1
                                && executors.contains(e1)));

        verify(cluster).assign(
                eq(slot2),
                eq("topology2"),
                argThat(executors ->
                        executors.size() == 1
                                && executors.contains(e2)));
    }

    // ============================================================
    // EXPERT 3: ERROR SCENARIOS FOR
    // scheduleTopologiesEvenly()
    // ============================================================

    @Test
    @DisplayName("Null cluster causes NullPointerException")
    void testScheduleTopologiesEvenlyNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, null));
    }

    @Test
    @DisplayName("Cluster failure is propagated")
    void testScheduleTopologiesEvenlyClusterFailure() {

        when(cluster.needsSchedulingTopologies())
                .thenThrow(
                        new IllegalStateException("Cluster unavailable"));

        IllegalStateException exception = assertThrows(
                IllegalStateException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, cluster));

        assertEquals(
                "Cluster unavailable",
                exception.getMessage());
    }

    @Test
    @DisplayName("Null available slot list causes exception")
    void testScheduleTopologiesEvenlyNullSlots() {

        ExecutorDetails e1 = executor(1, 1);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(topology, null);

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, cluster));
    }

    @Test
    @DisplayName("Cluster assignment failure is propagated")
    void testScheduleTopologiesEvenlyAssignmentFailure() {

        ExecutorDetails e1 = executor(1, 1);

        WorkerSlot workerSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(
                topology,
                Collections.singletonList(workerSlot));

        doThrow(new IllegalStateException("Assignment failed"))
                .when(cluster)
                .assign(
                        eq(workerSlot),
                        eq("topology1"),
                        anyCollection());

        IllegalStateException exception = assertThrows(
                IllegalStateException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, cluster));

        assertEquals(
                "Assignment failed",
                exception.getMessage());
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS FOR prepare()
    // ============================================================

    @Test
    @DisplayName("prepare accepts valid configuration")
    void testPrepareValidConfiguration() {

        Map<String, Object> configuration = new HashMap<>();

        configuration.put("storm.scheduler", "EvenScheduler");
        configuration.put("topology.workers", 2);

        assertDoesNotThrow(
                () -> scheduler.prepare(
                        configuration, metricsRegistry));
    }

    // ============================================================
    // EXPERT 2: EDGE CASES FOR prepare()
    // ============================================================

    @Test
    @DisplayName("prepare accepts empty configuration")
    void testPrepareEmptyConfiguration() {

        assertDoesNotThrow(
                () -> scheduler.prepare(
                        Collections.emptyMap(),
                        metricsRegistry));
    }

    @Test
    @DisplayName("prepare accepts null configuration")
    void testPrepareNullConfiguration() {

        assertDoesNotThrow(
                () -> scheduler.prepare(
                        null, metricsRegistry));
    }

    @Test
    @DisplayName("prepare accepts null metrics registry")
    void testPrepareNullMetricsRegistry() {

        assertDoesNotThrow(
                () -> scheduler.prepare(
                        Collections.emptyMap(),
                        null));
    }

    // ============================================================
    // EXPERT 3: ADDITIONAL TESTS FOR prepare()
    // ============================================================

    @Test
    @DisplayName("prepare does not modify configuration")
    void testPrepareDoesNotModifyConfiguration() {

        Map<String, Object> configuration = new HashMap<>();

        configuration.put("key", "value");

        Map<String, Object> original =
                new HashMap<>(configuration);

        scheduler.prepare(configuration, metricsRegistry);

        assertEquals(original, configuration);
    }

    @Test
    @DisplayName("prepare can be invoked repeatedly")
    void testPrepareRepeatedCalls() {

        assertDoesNotThrow(() -> {

            scheduler.prepare(
                    Collections.emptyMap(),
                    metricsRegistry);

            scheduler.prepare(
                    Collections.emptyMap(),
                    metricsRegistry);

            scheduler.prepare(null, null);
        });
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS FOR schedule()
    // ============================================================

    @Test
    @DisplayName("schedule assigns executor to available slot")
    void testScheduleBasic() {

        ExecutorDetails e1 = executor(1, 1);

        WorkerSlot workerSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(
                topology,
                Collections.singletonList(workerSlot));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(workerSlot),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 1
                                && executors.contains(e1)));
    }

    @Test
    @DisplayName("schedule distributes multiple executors")
    void testScheduleMultipleExecutors() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);

        TopologyDetails topology =
                createTopology("topology1", 2, e1, e2, e3, e4);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2));

        scheduler.schedule(topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(2, assignments.size());

        assertEquals(
                new HashSet<>(Arrays.asList(e1, e2, e3, e4)),
                flattenExecutors(assignments));
    }

    // ============================================================
    // EXPERT 2: EDGE CASES FOR schedule()
    // ============================================================

    @Test
    @DisplayName("schedule performs no assignments for empty topology list")
    void testScheduleNoTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("schedule performs no assignments without slots")
    void testScheduleNoSlots() {

        ExecutorDetails e1 = executor(1, 1);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(
                topology,
                Collections.emptyList());

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyCollection());
    }

    @Test
    @DisplayName("schedule accepts null Topologies argument")
    void testScheduleNullTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        assertDoesNotThrow(
                () -> scheduler.schedule(null, cluster));

        verify(cluster).needsSchedulingTopologies();
    }

    // ============================================================
    // EXPERT 3: ERROR SCENARIOS FOR schedule()
    // ============================================================

    @Test
    @DisplayName("schedule propagates cluster failure")
    void testScheduleClusterFailure() {

        when(cluster.needsSchedulingTopologies())
                .thenThrow(
                        new IllegalStateException("Scheduling failed"));

        IllegalStateException exception = assertThrows(
                IllegalStateException.class,
                () -> scheduler.schedule(topologies, cluster));

        assertEquals(
                "Scheduling failed",
                exception.getMessage());
    }

    @Test
    @DisplayName("schedule throws exception for null cluster")
    void testScheduleNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> scheduler.schedule(topologies, null));
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS FOR config()
    // ============================================================

    @Test
    @DisplayName("config returns empty map")
    void testConfigReturnsEmptyMap() {

        Map<String, Map<String, Double>> configuration =
                scheduler.config();

        assertNotNull(configuration);
        assertTrue(configuration.isEmpty());
    }

    // ============================================================
    // EXPERT 2: EDGE CASES FOR config()
    // ============================================================

    @Test
    @DisplayName("config returns empty map on repeated calls")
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

    // ============================================================
    // EXPERT 3: ERROR SCENARIOS FOR config()
    // ============================================================

    @Test
    @DisplayName("config returns immutable map")
    void testConfigImmutable() {

        Map<String, Map<String, Double>> configuration =
                scheduler.config();

        assertThrows(
                UnsupportedOperationException.class,
                () -> configuration.put(
                        "test",
                        Collections.singletonMap("value", 1.0)));
    }

    @Test
    @DisplayName("config remains empty after prepare")
    void testConfigAfterPrepare() {

        Map<String, Object> configuration = new HashMap<>();

        configuration.put("topology.workers", 5);

        scheduler.prepare(configuration, metricsRegistry);

        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // ============================================================
    // ADDITIONAL INTEGRATION AND REGRESSION TESTS
    // ============================================================

    @Test
    @DisplayName("All executors are assigned exactly once")
    void testEveryExecutorAssignedExactlyOnce() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);
        ExecutorDetails e5 = executor(5, 5);
        ExecutorDetails e6 = executor(6, 6);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);
        WorkerSlot slot3 = slot("node3", 6700);

        TopologyDetails topology = createTopology(
                "topology1",
                3,
                e1, e2, e3, e4, e5, e6);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2, slot3));

        scheduler.schedule(topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        List<ExecutorDetails> allAssigned = new ArrayList<>();

        for (List<ExecutorDetails> executors : assignments.values()) {
            allAssigned.addAll(executors);
        }

        assertEquals(6, allAssigned.size());

        assertEquals(
                6,
                new HashSet<>(allAssigned).size());

        assertEquals(
                new HashSet<>(
                        Arrays.asList(e1, e2, e3, e4, e5, e6)),
                new HashSet<>(allAssigned));
    }

    @Test
    @DisplayName("Executor distribution is balanced across workers")
    void testBalancedExecutorDistribution() {

        ExecutorDetails[] executors = new ExecutorDetails[10];

        for (int i = 0; i < 10; i++) {
            executors[i] = executor(i + 1, i + 1);
        }

        List<WorkerSlot> slots = Arrays.asList(
                slot("node1", 6700),
                slot("node2", 6700),
                slot("node3", 6700));

        TopologyDetails topology =
                createTopology("topology1", 3, executors);

        configureCluster(topology, slots);

        scheduler.schedule(topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(3, assignments.size());

        List<Integer> counts = assignments.values()
                .stream()
                .map(List::size)
                .toList();

        int maximum = Collections.max(counts);
        int minimum = Collections.min(counts);

        assertTrue(
                maximum - minimum <= 1,
                "Executor distribution must be balanced");
    }

    @Test
    @DisplayName("Scheduling uses only available worker slots")
    void testSchedulingUsesOnlyAvailableSlots() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot available1 = slot("node1", 6700);
        WorkerSlot available2 = slot("node2", 6700);

        Set<WorkerSlot> availableSlots = new HashSet<>(
                Arrays.asList(available1, available2));

        TopologyDetails topology =
                createTopology("topology1", 2, e1, e2);

        configureCluster(
                topology,
                Arrays.asList(available1, available2));

        scheduler.schedule(topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertTrue(
                availableSlots.containsAll(assignments.keySet()));
    }

    @Test
    @DisplayName("Scheduler respects executor start task ordering")
    void testExecutorStartTaskOrdering() {

        ExecutorDetails e1 = executor(10, 10);
        ExecutorDetails e2 = executor(1, 1);
        ExecutorDetails e3 = executor(5, 5);
        ExecutorDetails e4 = executor(2, 2);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);

        TopologyDetails topology =
                createTopology("topology1", 2, e1, e2, e3, e4);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2));

        scheduler.schedule(topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(
                new HashSet<>(Arrays.asList(e2, e3)),
                new HashSet<>(assignments.get(slot1)));

        assertEquals(
                new HashSet<>(Arrays.asList(e4, e1)),
                new HashSet<>(assignments.get(slot2)));
    }

    @Test
    @DisplayName("Scheduler supports executor task ranges")
    void testExecutorTaskRanges() {

        ExecutorDetails e1 = executor(1, 3);
        ExecutorDetails e2 = executor(4, 6);

        WorkerSlot workerSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, e1, e2);

        configureCluster(
                topology,
                Collections.singletonList(workerSlot));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(workerSlot),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 2
                                && executors.contains(e1)
                                && executors.contains(e2)));
    }

    @Test
    @DisplayName("Scheduler does not modify topology executor set")
    void testTopologyExecutorSetUnchanged() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        Set<ExecutorDetails> originalExecutors =
                new HashSet<>(Arrays.asList(e1, e2, e3));

        TopologyDetails topology =
                createTopology("topology1", 2, e1, e2, e3);

        configureCluster(
                topology,
                Arrays.asList(
                        slot("node1", 6700),
                        slot("node2", 6700)));

        scheduler.schedule(topologies, cluster);

        assertEquals(
                originalExecutors,
                topology.getExecutors());
    }

    @Test
    @DisplayName("Scheduler can be prepared and then used")
    void testPrepareAndScheduleIntegration() {

        Map<String, Object> configuration = new HashMap<>();

        configuration.put("topology.workers", 1);

        scheduler.prepare(configuration, metricsRegistry);

        ExecutorDetails e1 = executor(1, 1);

        WorkerSlot workerSlot = slot("node1", 6700);

        TopologyDetails topology =
                createTopology("topology1", 1, e1);

        configureCluster(
                topology,
                Collections.singletonList(workerSlot));

        assertDoesNotThrow(
                () -> scheduler.schedule(topologies, cluster));

        verify(cluster).assign(
                eq(workerSlot),
                eq("topology1"),
                argThat(executors ->
                        executors.size() == 1
                                && executors.contains(e1)));
    }

    @Test
    @DisplayName("Scheduling is independent of input executor set order")
    void testSchedulingIndependentOfExecutorSetOrder() {

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);

        WorkerSlot slot1 = slot("node1", 6700);
        WorkerSlot slot2 = slot("node2", 6700);

        TopologyDetails topology =
                createTopology("topology1", 2, e4, e2, e1, e3);

        configureCluster(
                topology,
                Arrays.asList(slot1, slot2));

        scheduler.schedule(topologies, cluster);

        Map<WorkerSlot, List<ExecutorDetails>> assignments =
                captureAssignments("topology1");

        assertEquals(
                new HashSet<>(Arrays.asList(e1, e3)),
                new HashSet<>(assignments.get(slot1)));

        assertEquals(
                new HashSet<>(Arrays.asList(e2, e4)),
                new HashSet<>(assignments.get(slot2)));
    }
}
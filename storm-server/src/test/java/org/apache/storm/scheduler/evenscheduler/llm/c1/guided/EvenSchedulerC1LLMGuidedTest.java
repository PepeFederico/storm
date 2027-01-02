package org.apache.storm.scheduler.evenscheduler.llm.c1.guided;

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

class EvenSchedulerC1LLMGuidedTest {

    private EvenScheduler scheduler;
    private Cluster cluster;
    private Topologies topologies;
    private TopologyDetails topology;
    private SchedulerAssignment existingAssignment;

    private static final String TOPOLOGY_ID = "topology-1";

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();

        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
        topology = mock(TopologyDetails.class);
        existingAssignment = mock(SchedulerAssignment.class);
    }

    private WorkerSlot slot(String nodeId, int port) {
        return new WorkerSlot(nodeId, port);
    }

    private ExecutorDetails executor(int startTask, int endTask) {
        return new ExecutorDetails(startTask, endTask);
    }

    private Set<ExecutorDetails> executors(ExecutorDetails... values) {
        return new HashSet<>(Arrays.asList(values));
    }

    private void configureTopology(
            Set<ExecutorDetails> executorSet,
            int numWorkers,
            List<WorkerSlot> availableSlots) {

        when(topology.getId()).thenReturn(TOPOLOGY_ID);
        when(topology.getExecutors()).thenReturn(executorSet);
        when(topology.getNumWorkers()).thenReturn(numWorkers);

        when(cluster.getAvailableSlots()).thenReturn(availableSlots);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existingAssignment);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());
    }

    private List<ExecutorDetails> getAssignedExecutors() {

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> captor =
                ArgumentCaptor.forClass(List.class);

        verify(cluster, atLeastOnce())
                .assign(any(WorkerSlot.class), eq(TOPOLOGY_ID), captor.capture());

        List<ExecutorDetails> result = new ArrayList<>();

        for (List<ExecutorDetails> list : captor.getAllValues()) {
            result.addAll(list);
        }

        return result;
    }

    // ============================================================
    // EXPERT 1: FUNCTIONAL TESTS
    // ============================================================

    @Test
    @DisplayName("sortSlots sorts ports in ascending order on one node")
    void testSortSlotsSingleNode() {

        WorkerSlot s1 = slot("node-A", 6702);
        WorkerSlot s2 = slot("node-A", 6700);
        WorkerSlot s3 = slot("node-A", 6701);

        List<WorkerSlot> input = Arrays.asList(s1, s2, s3);

        List<WorkerSlot> result = EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(3, result.size());

        assertEquals(
                Arrays.asList(s2, s3, s1),
                result
        );
    }

    @Test
    @DisplayName("sortSlots preserves all slots across multiple nodes")
    void testSortSlotsMultipleNodes() {

        WorkerSlot a1 = slot("node-A", 6700);
        WorkerSlot a2 = slot("node-A", 6701);
        WorkerSlot b1 = slot("node-B", 6700);
        WorkerSlot b2 = slot("node-B", 6701);

        List<WorkerSlot> input =
                Arrays.asList(a2, b2, a1, b1);

        List<WorkerSlot> result = EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals(
                new HashSet<>(input),
                new HashSet<>(result)
        );
    }

    @Test
    @DisplayName("sortSlots prioritizes the node with more available slots")
    void testSortSlotsUnevenNodeDistribution() {

        WorkerSlot a1 = slot("node-A", 6700);
        WorkerSlot a2 = slot("node-A", 6701);
        WorkerSlot a3 = slot("node-A", 6702);

        WorkerSlot b1 = slot("node-B", 6700);

        List<WorkerSlot> input =
                Arrays.asList(b1, a3, a1, a2);

        List<WorkerSlot> result = EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(4, result.size());

        assertEquals("node-A", result.get(0).getNodeId());
        assertEquals(6700, result.get(0).getPort());

        assertEquals(
                new HashSet<>(input),
                new HashSet<>(result)
        );
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors groups executors by slot")
    void testGetAliveAssignedWorkerSlotExecutors() {

        WorkerSlot slot1 = slot("node-A", 6700);
        WorkerSlot slot2 = slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        Map<ExecutorDetails, WorkerSlot> assignment =
                new HashMap<>();

        assignment.put(e1, slot1);
        assignment.put(e2, slot1);
        assignment.put(e3, slot2);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existingAssignment);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(assignment);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(
                new HashSet<>(Arrays.asList(e1, e2)),
                new HashSet<>(result.get(slot1))
        );

        assertEquals(
                Collections.singleton(e3),
                new HashSet<>(result.get(slot2))
        );
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles empty assignment")
    void testGetAliveAssignedWorkerSlotExecutorsEmpty() {

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existingAssignment);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly assigns executors to available slots")
    void testScheduleTopologiesEvenlyBasic() {

        WorkerSlot s1 = slot("node-A", 6700);
        WorkerSlot s2 = slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);

        configureTopology(
                executors(e1, e2, e3, e4),
                2,
                Arrays.asList(s1, s2)
        );

        EvenScheduler.scheduleTopologiesEvenly(
                topologies, cluster);

        verify(cluster, times(2))
                .assign(any(WorkerSlot.class), eq(TOPOLOGY_ID), any());

        List<ExecutorDetails> assigned = getAssignedExecutors();

        assertEquals(4, assigned.size());

        assertEquals(
                executors(e1, e2, e3, e4),
                new HashSet<>(assigned)
        );
    }

    @Test
    @DisplayName("schedule delegates to topology scheduling")
    void testScheduleBasic() {

        WorkerSlot s1 = slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 1);

        configureTopology(
                executors(e1),
                1,
                Collections.singletonList(s1)
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(1))
                .assign(any(WorkerSlot.class), eq(TOPOLOGY_ID), any());

        assertEquals(
                Collections.singleton(e1),
                new HashSet<>(getAssignedExecutors())
        );
    }

    @Test
    @DisplayName("prepare accepts valid configuration")
    void testPrepareBasic() {

        Map<String, Object> conf = new HashMap<>();

        conf.put("scheduler.test", "value");
        conf.put("scheduler.workers", 2);

        StormMetricsRegistry registry =
                mock(StormMetricsRegistry.class);

        assertDoesNotThrow(
                () -> scheduler.prepare(conf, registry)
        );
    }

    @Test
    @DisplayName("config returns an empty map")
    void testConfigBasic() {

        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // ============================================================
    // EXPERT 2: EDGE CASE AND BOUNDARY TESTS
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
                EvenScheduler.sortSlots(Collections.emptyList())
        );
    }

    @Test
    @DisplayName("sortSlots handles a single available slot")
    void testSortSlotsSingleSlot() {

        WorkerSlot s1 = slot("node-A", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(
                        Collections.singletonList(s1));

        assertNotNull(result);
        assertEquals(1, result.size());
        assertEquals(s1, result.get(0));
    }

    @Test
    @DisplayName("sortSlots preserves duplicate slot entries")
    void testSortSlotsDuplicateSlots() {

        WorkerSlot s1 = slot("node-A", 6700);

        List<WorkerSlot> input = Arrays.asList(s1, s1);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(2, result.size());

        assertEquals(s1, result.get(0));
        assertEquals(s1, result.get(1));
    }

    @Test
    @DisplayName("sortSlots handles different port values")
    void testSortSlotsDifferentPorts() {

        WorkerSlot s1 = slot("node-A", 6705);
        WorkerSlot s2 = slot("node-A", 6700);
        WorkerSlot s3 = slot("node-A", 6703);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(
                        Arrays.asList(s1, s2, s3));

        assertNotNull(result);

        assertEquals(6700, result.get(0).getPort());
        assertEquals(6703, result.get(1).getPort());
        assertEquals(6705, result.get(2).getPort());
    }

    @Test
    @DisplayName("schedule does not assign when no topologies need scheduling")
    void testScheduleNoTopologies() {

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("schedule does not assign when no slots are available")
    void testScheduleNoAvailableSlots() {

        ExecutorDetails e1 = executor(1, 1);

        configureTopology(
                executors(e1),
                1,
                Collections.emptyList()
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("schedule handles more requested workers than available slots")
    void testScheduleMoreWorkersThanSlots() {

        WorkerSlot s1 = slot("node-A", 6700);
        WorkerSlot s2 = slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        configureTopology(
                executors(e1, e2, e3),
                10,
                Arrays.asList(s1, s2)
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(2))
                .assign(any(WorkerSlot.class), eq(TOPOLOGY_ID), any());

        List<ExecutorDetails> assigned = getAssignedExecutors();

        assertEquals(3, assigned.size());

        assertEquals(
                executors(e1, e2, e3),
                new HashSet<>(assigned)
        );
    }

    @Test
    @DisplayName("schedule uses only the requested number of workers")
    void testScheduleFewerWorkersThanSlots() {

        WorkerSlot s1 = slot("node-A", 6700);
        WorkerSlot s2 = slot("node-B", 6700);
        WorkerSlot s3 = slot("node-C", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        configureTopology(
                executors(e1, e2, e3),
                1,
                Arrays.asList(s1, s2, s3)
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(1))
                .assign(any(WorkerSlot.class), eq(TOPOLOGY_ID), any());

        assertEquals(
                executors(e1, e2, e3),
                new HashSet<>(getAssignedExecutors())
        );
    }

    @Test
    @DisplayName("schedule does not assign when no workers are requested")
    void testScheduleZeroWorkers() {

        WorkerSlot s1 = slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 1);

        configureTopology(
                executors(e1),
                0,
                Collections.singletonList(s1)
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("schedule does not assign when executor set is empty")
    void testScheduleEmptyExecutors() {

        WorkerSlot s1 = slot("node-A", 6700);

        configureTopology(
                Collections.emptySet(),
                1,
                Collections.singletonList(s1)
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("prepare accepts null configuration and registry")
    void testPrepareNullArguments() {

        assertDoesNotThrow(
                () -> scheduler.prepare(null, null)
        );
    }

    @Test
    @DisplayName("prepare accepts empty configuration")
    void testPrepareEmptyConfiguration() {

        assertDoesNotThrow(
                () -> scheduler.prepare(
                        Collections.emptyMap(),
                        mock(StormMetricsRegistry.class))
        );
    }

    @Test
    @DisplayName("config returns an unmodifiable empty map")
    void testConfigUnmodifiable() {

        Map<String, Map<String, Double>> result =
                scheduler.config();

        assertThrows(
                UnsupportedOperationException.class,
                () -> result.put("test", Collections.emptyMap())
        );
    }

    @Test
    @DisplayName("config returns an empty map on repeated calls")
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
    // EXPERT 3: INTEGRATION AND EXCEPTION TESTS
    // ============================================================

    @Test
    @DisplayName("sortSlots throws exception for null slot element")
    void testSortSlotsNullElement() {

        List<WorkerSlot> input = new ArrayList<>();

        input.add(slot("node-A", 6700));
        input.add(null);

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.sortSlots(input)
        );
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors rejects null cluster")
    void testGetAliveAssignedWorkerSlotExecutorsNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler
                        .getAliveAssignedWorkerSlotExecutors(
                                null, TOPOLOGY_ID)
        );
    }

    @Test
    @DisplayName("schedule rejects null cluster")
    void testScheduleNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> scheduler.schedule(topologies, null)
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly rejects null cluster")
    void testScheduleTopologiesEvenlyNullCluster() {

        assertThrows(
                NullPointerException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(
                        topologies, null)
        );
    }

    @Test
    @DisplayName("schedule preserves existing executor assignments")
    void testSchedulePreservesExistingAssignments() {

        WorkerSlot existingSlot =
                slot("node-A", 6700);

        WorkerSlot availableSlot =
                slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        configureTopology(
                executors(e1, e2, e3),
                2,
                Collections.singletonList(availableSlot)
        );

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(e1, existingSlot);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(existing);

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(1))
                .assign(
                        eq(availableSlot),
                        eq(TOPOLOGY_ID),
                        any()
                );

        List<ExecutorDetails> assigned =
                getAssignedExecutors();

        assertEquals(2, assigned.size());

        assertTrue(assigned.contains(e2));
        assertTrue(assigned.contains(e3));

        assertFalse(assigned.contains(e1));
    }

    @Test
    @DisplayName("schedule does not reassign executors when all are alive")
    void testScheduleAllExecutorsAlreadyAssigned() {

        WorkerSlot existingSlot =
                slot("node-A", 6700);

        WorkerSlot availableSlot =
                slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        configureTopology(
                executors(e1, e2),
                1,
                Collections.singletonList(availableSlot)
        );

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(e1, existingSlot);
        existing.put(e2, existingSlot);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(existing);

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("schedule does not assign when existing workers satisfy worker count")
    void testScheduleExistingWorkersSatisfyCount() {

        WorkerSlot existingSlot =
                slot("node-A", 6700);

        WorkerSlot availableSlot =
                slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        configureTopology(
                executors(e1, e2),
                1,
                Collections.singletonList(availableSlot)
        );

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(e1, existingSlot);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(existing);

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("schedule distributes executors across two workers")
    void testScheduleRoundRobinDistribution() {

        WorkerSlot s1 = slot("node-A", 6700);
        WorkerSlot s2 = slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);

        configureTopology(
                executors(e1, e2, e3, e4),
                2,
                Arrays.asList(s1, s2)
        );

        scheduler.schedule(topologies, cluster);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> captor =
                ArgumentCaptor.forClass(List.class);

        verify(cluster, times(2))
                .assign(
                        any(WorkerSlot.class),
                        eq(TOPOLOGY_ID),
                        captor.capture()
                );

        List<List<ExecutorDetails>> assignments =
                captor.getAllValues();

        assertEquals(2, assignments.size());

        assertEquals(2, assignments.get(0).size());
        assertEquals(2, assignments.get(1).size());

        Set<ExecutorDetails> assigned =
                assignments.stream()
                        .flatMap(List::stream)
                        .collect(Collectors.toSet());

        assertEquals(
                executors(e1, e2, e3, e4),
                assigned
        );
    }

    @Test
    @DisplayName("schedule handles one executor across multiple slots")
    void testScheduleSingleExecutorMultipleSlots() {

        WorkerSlot s1 = slot("node-A", 6700);
        WorkerSlot s2 = slot("node-B", 6700);
        WorkerSlot s3 = slot("node-C", 6700);

        ExecutorDetails e1 = executor(1, 1);

        configureTopology(
                executors(e1),
                3,
                Arrays.asList(s1, s2, s3)
        );

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(1))
                .assign(any(WorkerSlot.class), eq(TOPOLOGY_ID), any());

        assertEquals(
                Collections.singleton(e1),
                new HashSet<>(getAssignedExecutors())
        );
    }

    @Test
    @DisplayName("schedule handles executors with nonconsecutive task IDs")
    void testScheduleNonConsecutiveTaskIds() {

        WorkerSlot s1 = slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 3);
        ExecutorDetails e2 = executor(10, 15);
        ExecutorDetails e3 = executor(20, 25);

        configureTopology(
                executors(e1, e2, e3),
                1,
                Collections.singletonList(s1)
        );

        scheduler.schedule(topologies, cluster);

        List<ExecutorDetails> assigned =
                getAssignedExecutors();

        assertEquals(3, assigned.size());

        assertEquals(
                executors(e1, e2, e3),
                new HashSet<>(assigned)
        );
    }

    @Test
    @DisplayName("schedule supports multiple topologies")
    void testScheduleMultipleTopologies() {

        TopologyDetails topology2 =
                mock(TopologyDetails.class);

        String topologyId2 = "topology-2";

        WorkerSlot s1 = slot("node-A", 6700);
        WorkerSlot s2 = slot("node-B", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(topology, topology2));

        when(cluster.getAvailableSlots())
                .thenReturn(Arrays.asList(s1, s2));

        when(topology.getId()).thenReturn(TOPOLOGY_ID);
        when(topology.getExecutors())
                .thenReturn(executors(e1));
        when(topology.getNumWorkers()).thenReturn(1);

        when(topology2.getId()).thenReturn(topologyId2);
        when(topology2.getExecutors())
                .thenReturn(executors(e2));
        when(topology2.getNumWorkers()).thenReturn(1);

        SchedulerAssignment assignment1 =
                mock(SchedulerAssignment.class);

        SchedulerAssignment assignment2 =
                mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(assignment1);

        when(cluster.getAssignmentById(topologyId2))
                .thenReturn(assignment2);

        when(assignment1.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        when(assignment2.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        scheduler.schedule(topologies, cluster);

        verify(cluster, times(1))
                .assign(
                        any(WorkerSlot.class),
                        eq(TOPOLOGY_ID),
                        any()
                );

        verify(cluster, times(1))
                .assign(
                        any(WorkerSlot.class),
                        eq(topologyId2),
                        any()
                );
    }

    @Test
    @DisplayName("schedule does not modify the executor set")
    void testScheduleDoesNotModifyExecutorSet() {

        WorkerSlot s1 = slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        Set<ExecutorDetails> original =
                executors(e1, e2);

        Set<ExecutorDetails> snapshot =
                new HashSet<>(original);

        configureTopology(
                original,
                1,
                Collections.singletonList(s1)
        );

        scheduler.schedule(topologies, cluster);

        assertEquals(snapshot, original);
    }

    @Test
    @DisplayName("sortSlots does not modify the original input list")
    void testSortSlotsDoesNotModifyInput() {

        WorkerSlot s1 = slot("node-A", 6702);
        WorkerSlot s2 = slot("node-A", 6700);
        WorkerSlot s3 = slot("node-A", 6701);

        List<WorkerSlot> input =
                new ArrayList<>(Arrays.asList(s1, s2, s3));

        List<WorkerSlot> original =
                new ArrayList<>(input);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(input);

        assertNotNull(result);

        assertEquals(original, input);

        assertEquals(
                Arrays.asList(s2, s3, s1),
                result
        );
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors does not modify original assignment")
    void testGetAliveAssignedDoesNotModifyAssignment() {

        WorkerSlot s1 = slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        Map<ExecutorDetails, WorkerSlot> assignment =
                new HashMap<>();

        assignment.put(e1, s1);
        assignment.put(e2, s1);

        Map<ExecutorDetails, WorkerSlot> snapshot =
                new HashMap<>(assignment);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existingAssignment);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(assignment);

        EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                cluster, TOPOLOGY_ID);

        assertEquals(snapshot, assignment);
    }

    @Test
    @DisplayName("schedule handles no available slots with existing assignments")
    void testScheduleNoAvailableSlotsWithExistingAssignment() {

        WorkerSlot existingSlot =
                slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        configureTopology(
                executors(e1, e2),
                2,
                Collections.emptyList()
        );

        Map<ExecutorDetails, WorkerSlot> existing =
                new HashMap<>();

        existing.put(e1, existingSlot);

        when(existingAssignment.getExecutorToSlot())
                .thenReturn(existing);

        scheduler.schedule(topologies, cluster);

        verify(cluster, never())
                .assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    @DisplayName("schedule propagates exceptions from cluster")
    void testScheduleClusterException() {

        when(cluster.needsSchedulingTopologies())
                .thenThrow(new IllegalStateException(
                        "Cluster scheduling failure"));

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> scheduler.schedule(topologies, cluster)
                );

        assertEquals(
                "Cluster scheduling failure",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly propagates cluster exceptions")
    void testScheduleTopologiesEvenlyClusterException() {

        when(cluster.needsSchedulingTopologies())
                .thenThrow(new IllegalStateException(
                        "Unable to retrieve topologies"));

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> EvenScheduler.scheduleTopologiesEvenly(
                                topologies, cluster)
                );

        assertEquals(
                "Unable to retrieve topologies",
                exception.getMessage()
        );
    }

    @Test
    @DisplayName("schedule propagates assignment failures")
    void testScheduleAssignmentFailure() {

        WorkerSlot s1 = slot("node-A", 6700);

        ExecutorDetails e1 = executor(1, 1);

        configureTopology(
                executors(e1),
                1,
                Collections.singletonList(s1)
        );

        doThrow(new IllegalStateException("Assignment failed"))
                .when(cluster)
                .assign(
                        any(WorkerSlot.class),
                        eq(TOPOLOGY_ID),
                        any()
                );

        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> scheduler.schedule(topologies, cluster)
                );

        assertEquals(
                "Assignment failed",
                exception.getMessage()
        );
    }
}

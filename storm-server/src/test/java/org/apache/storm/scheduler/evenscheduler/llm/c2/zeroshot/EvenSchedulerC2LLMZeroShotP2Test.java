package org.apache.storm.scheduler.evenscheduler.llm.c2.zeroshot;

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

class EvenSchedulerC2LLMZeroShotP2Test {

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

    private WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private void verifyAssignedExecutors(
            WorkerSlot expectedSlot,
            String topologyId,
            ExecutorDetails... expectedExecutors) {

        Set<ExecutorDetails> expected =
                new HashSet<>(Arrays.asList(expectedExecutors));

        verify(cluster).assign(
                eq(expectedSlot),
                eq(topologyId),
                argThat(actual ->
                        actual != null
                                && actual.size() == expectedExecutors.length
                                && new HashSet<>(actual).equals(expected)));
    }

    private ExecutorDetails executor(int start, int end) {
        return new ExecutorDetails(start, end);
    }

    private Set<ExecutorDetails> executorSet(ExecutorDetails... executors) {
        return new HashSet<>(Arrays.asList(executors));
    }

    private void configureTopology(
            Set<ExecutorDetails> executors,
            int workers,
            List<WorkerSlot> availableSlots) {

        when(topology.getExecutors()).thenReturn(executors);
        when(topology.getNumWorkers()).thenReturn(workers);
        when(cluster.getAvailableSlots()).thenReturn(availableSlots);
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));
        when(topologies.getById(TOPOLOGY_ID)).thenReturn(topology);
    }

    private Map<ExecutorDetails, WorkerSlot> assignment(
            ExecutorDetails executor,
            WorkerSlot slot) {

        Map<ExecutorDetails, WorkerSlot> result = new HashMap<>();
        result.put(executor, slot);
        return result;
    }

    private Set<ExecutorDetails> captureAssignedExecutors() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> captor =
                ArgumentCaptor.forClass(List.class);

        verify(cluster, atLeastOnce()).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                captor.capture());

        Set<ExecutorDetails> result = new HashSet<>();

        for (List<ExecutorDetails> executors : captor.getAllValues()) {
            result.addAll(executors);
        }

        return result;
    }

    // ============================================================
    // sortSlots()
    // ============================================================

    @Test
    @DisplayName("sortSlots returns null for null input")
    void testSortSlotsNull() {
        assertNull(EvenScheduler.sortSlots(null));
    }

    @Test
    @DisplayName("sortSlots returns null for empty input")
    void testSortSlotsEmpty() {
        assertNull(EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    @DisplayName("sortSlots preserves a single slot")
    void testSortSlotsSingleSlot() {
        WorkerSlot workerSlot = slot("node-a", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Collections.singletonList(workerSlot));

        assertEquals(Collections.singletonList(workerSlot), result);
    }

    @Test
    @DisplayName("sortSlots sorts ports ascending within one node")
    void testSortSlotsSameNodePortsAscending() {
        WorkerSlot s1 = slot("node-a", 6702);
        WorkerSlot s2 = slot("node-a", 6700);
        WorkerSlot s3 = slot("node-a", 6701);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(s1, s2, s3));

        assertEquals(Arrays.asList(s2, s3, s1), result);
    }

    @Test
    @DisplayName("sortSlots prioritizes nodes with more available slots")
    void testSortSlotsPrioritizesLargerGroups() {
        WorkerSlot a1 = slot("node-a", 6700);
        WorkerSlot b1 = slot("node-b", 6700);
        WorkerSlot b2 = slot("node-b", 6701);
        WorkerSlot b3 = slot("node-b", 6702);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(a1, b3, b1, b2));

        assertNotNull(result);
        assertEquals(4, result.size());
        assertEquals(b1, result.get(0));
        assertEquals(b2, result.get(2));
        assertEquals(new HashSet<>(Arrays.asList(a1, b1, b2, b3)),
                new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots interleaves slots across nodes")
    void testSortSlotsInterleaving() {
        WorkerSlot a1 = slot("node-a", 6700);
        WorkerSlot a2 = slot("node-a", 6701);
        WorkerSlot b1 = slot("node-b", 6700);
        WorkerSlot b2 = slot("node-b", 6701);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(a2, b2, a1, b1));

        assertEquals(Arrays.asList(a1, b1, a2, b2), result);
    }

    @Test
    @DisplayName("sortSlots handles unequal group sizes")
    void testSortSlotsUnequalGroups() {
        WorkerSlot a1 = slot("node-a", 6700);
        WorkerSlot a2 = slot("node-a", 6701);
        WorkerSlot a3 = slot("node-a", 6702);
        WorkerSlot b1 = slot("node-b", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(a3, b1, a2, a1));

        assertEquals(Arrays.asList(a1, b1, a2, a3), result);
    }

    @Test
    @DisplayName("sortSlots uses deterministic node ordering for equal groups")
    void testSortSlotsDeterministicNodeOrdering() {
        WorkerSlot z = slot("node-z", 6700);
        WorkerSlot a = slot("node-a", 6700);
        WorkerSlot m = slot("node-m", 6700);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(z, m, a));

        assertEquals(Arrays.asList(a, m, z), result);
    }

    @Test
    @DisplayName("sortSlots does not modify the input list")
    void testSortSlotsDoesNotModifyInput() {
        List<WorkerSlot> input = new ArrayList<>(Arrays.asList(
                slot("node-b", 6702),
                slot("node-a", 6701),
                slot("node-a", 6700)));

        List<WorkerSlot> original = new ArrayList<>(input);

        EvenScheduler.sortSlots(input);

        assertEquals(original, input);
    }

    @Test
    @DisplayName("sortSlots preserves all input slots")
    void testSortSlotsPreservesAllSlots() {
        List<WorkerSlot> input = Arrays.asList(
                slot("node-a", 6700),
                slot("node-a", 6701),
                slot("node-b", 6700),
                slot("node-c", 6700),
                slot("node-c", 6701));

        List<WorkerSlot> result = EvenScheduler.sortSlots(input);

        assertNotNull(result);
        assertEquals(input.size(), result.size());
        assertEquals(new HashSet<>(input), new HashSet<>(result));
    }

    @Test
    @DisplayName("sortSlots supports extreme port values")
    void testSortSlotsExtremePorts() {
        WorkerSlot low = slot("node-a", Integer.MIN_VALUE);
        WorkerSlot high = slot("node-a", Integer.MAX_VALUE);
        WorkerSlot middle = slot("node-a", 0);

        List<WorkerSlot> result =
                EvenScheduler.sortSlots(Arrays.asList(high, low, middle));

        assertEquals(Arrays.asList(low, middle, high), result);
    }

    // ============================================================
    // getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles null cluster")
    void testGetAliveAssignedNullCluster() {
        assertTrue(EvenScheduler
                .getAliveAssignedWorkerSlotExecutors(null, TOPOLOGY_ID)
                .isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles null topology ID")
    void testGetAliveAssignedNullTopologyId() {
        assertTrue(EvenScheduler
                .getAliveAssignedWorkerSlotExecutors(cluster, null)
                .isEmpty());

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles empty topology ID")
    void testGetAliveAssignedEmptyTopologyId() {
        assertTrue(EvenScheduler
                .getAliveAssignedWorkerSlotExecutors(cluster, "")
                .isEmpty());

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles missing assignment")
    void testGetAliveAssignedMissingAssignment() {
        when(cluster.getAssignmentById(TOPOLOGY_ID)).thenReturn(null);

        assertTrue(EvenScheduler
                .getAliveAssignedWorkerSlotExecutors(cluster, TOPOLOGY_ID)
                .isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles null executor map")
    void testGetAliveAssignedNullExecutorMap() {
        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID)).thenReturn(existing);
        when(existing.getExecutorToSlot()).thenReturn(null);

        assertTrue(EvenScheduler
                .getAliveAssignedWorkerSlotExecutors(cluster, TOPOLOGY_ID)
                .isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors handles empty executor map")
    void testGetAliveAssignedEmptyExecutorMap() {
        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID)).thenReturn(existing);
        when(existing.getExecutorToSlot())
                .thenReturn(Collections.emptyMap());

        assertTrue(EvenScheduler
                .getAliveAssignedWorkerSlotExecutors(cluster, TOPOLOGY_ID)
                .isEmpty());
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors reverses one assignment")
    void testGetAliveAssignedSingleExecutor() {
        SchedulerAssignment existing = mock(SchedulerAssignment.class);
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("node-a", 6700);

        when(cluster.getAssignmentById(TOPOLOGY_ID)).thenReturn(existing);
        when(existing.getExecutorToSlot()).thenReturn(assignment(e1, s1));

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertEquals(1, result.size());
        assertEquals(Collections.singletonList(e1), result.get(s1));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors groups executors by slot")
    void testGetAliveAssignedMultipleExecutorsSameSlot() {
        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        WorkerSlot s1 = slot("node-a", 6700);

        Map<ExecutorDetails, WorkerSlot> existingMap = new HashMap<>();
        existingMap.put(e1, s1);
        existingMap.put(e2, s1);

        when(cluster.getAssignmentById(TOPOLOGY_ID)).thenReturn(existing);
        when(existing.getExecutorToSlot()).thenReturn(existingMap);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertEquals(1, result.size());
        assertEquals(executorSet(e1, e2),
                new HashSet<>(result.get(s1)));
    }

    @Test
    @DisplayName("getAliveAssignedWorkerSlotExecutors preserves distinct slots")
    void testGetAliveAssignedMultipleSlots() {
        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot s1 = slot("node-a", 6700);
        WorkerSlot s2 = slot("node-b", 6701);

        Map<ExecutorDetails, WorkerSlot> existingMap = new HashMap<>();
        existingMap.put(e1, s1);
        existingMap.put(e2, s2);

        when(cluster.getAssignmentById(TOPOLOGY_ID)).thenReturn(existing);
        when(existing.getExecutorToSlot()).thenReturn(existingMap);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                        cluster, TOPOLOGY_ID);

        assertEquals(2, result.size());
        assertEquals(Collections.singletonList(e1), result.get(s1));
        assertEquals(Collections.singletonList(e2), result.get(s2));
    }

    // ============================================================
    // scheduleTopologiesEvenly()
    // ============================================================

    @Test
    @DisplayName("scheduleTopologiesEvenly handles null topologies")
    void testScheduleTopologiesNullTopologies() {
        assertDoesNotThrow(() ->
                EvenScheduler.scheduleTopologiesEvenly(null, cluster));

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles null cluster")
    void testScheduleTopologiesNullCluster() {
        assertDoesNotThrow(() ->
                EvenScheduler.scheduleTopologiesEvenly(topologies, null));

        verifyNoInteractions(topologies);
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles empty topology collection")
    void testScheduleTopologiesEmptyCollection() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly skips null topology entries")
    void testScheduleTopologiesNullEntry() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(null));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly skips unregistered topology")
    void testScheduleTopologiesUnregisteredTopology() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.singletonList(topology));
        when(topologies.getById(TOPOLOGY_ID)).thenReturn(null);

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles null available slots")
    void testScheduleTopologiesNullAvailableSlots() {
        configureTopology(
                executorSet(executor(1, 1)),
                1,
                null);

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles empty available slots")
    void testScheduleTopologiesNoAvailableSlots() {
        configureTopology(
                executorSet(executor(1, 1)),
                1,
                Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles null executors")
    void testScheduleTopologiesNullExecutors() {
        configureTopology(
                null,
                1,
                Collections.singletonList(slot("node-a", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles empty executors")
    void testScheduleTopologiesEmptyExecutors() {
        configureTopology(
                Collections.emptySet(),
                1,
                Collections.singletonList(slot("node-a", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly rejects zero requested workers")
    void testScheduleTopologiesZeroWorkers() {
        configureTopology(
                executorSet(executor(1, 1)),
                0,
                Collections.singletonList(slot("node-a", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly rejects negative requested workers")
    void testScheduleTopologiesNegativeWorkers() {
        configureTopology(
                executorSet(executor(1, 1)),
                -1,
                Collections.singletonList(slot("node-a", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly assigns one executor to one slot")
    void testScheduleTopologiesSingleExecutor() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("node-a", 6700);

        configureTopology(
                executorSet(e1),
                1,
                Collections.singletonList(s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(e1)));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly assigns multiple executors to one worker")
    void testScheduleTopologiesMultipleExecutorsOneWorker() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot s1 = slot("node-a", 6700);

        configureTopology(
                executorSet(e1, e2, e3),
                1,
                Collections.singletonList(s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verifyAssignedExecutors(s1, TOPOLOGY_ID, e1, e2, e3);

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly distributes executors round-robin")
    void testScheduleTopologiesRoundRobin() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);
        ExecutorDetails e4 = executor(4, 4);
        ExecutorDetails e5 = executor(5, 5);

        WorkerSlot s1 = slot("node-a", 6700);
        WorkerSlot s2 = slot("node-b", 6700);

        configureTopology(
                executorSet(e1, e2, e3, e4, e5),
                2,
                Arrays.asList(s2, s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verifyAssignedExecutors(s1, TOPOLOGY_ID, e1, e3, e5);
        verifyAssignedExecutors(s2, TOPOLOGY_ID, e2, e4);

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly preserves all executors regardless of list ordering")
    void testScheduleTopologiesExecutorOrdering() {
        ExecutorDetails e1 = executor(10, 10);
        ExecutorDetails e2 = executor(1, 1);
        ExecutorDetails e3 = executor(5, 5);

        WorkerSlot s1 = slot("node-a", 6700);

        configureTopology(
                executorSet(e1, e2, e3),
                1,
                Collections.singletonList(s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verifyAssignedExecutors(s1, TOPOLOGY_ID, e1, e2, e3);

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly caps workers by available slots")
    void testScheduleTopologiesWorkersExceedAvailableSlots() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);
        ExecutorDetails e3 = executor(3, 3);

        WorkerSlot s1 = slot("node-a", 6700);
        WorkerSlot s2 = slot("node-b", 6700);

        configureTopology(
                executorSet(e1, e2, e3),
                10,
                Arrays.asList(s1, s2));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());

        assertEquals(executorSet(e1, e2, e3),
                captureAssignedExecutors());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly uses only requested worker count")
    void testScheduleTopologiesFewerWorkersThanSlots() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot s1 = slot("node-a", 6700);
        WorkerSlot s2 = slot("node-b", 6700);
        WorkerSlot s3 = slot("node-c", 6700);

        configureTopology(
                executorSet(e1, e2),
                1,
                Arrays.asList(s3, s2, s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verifyAssignedExecutors(s1, TOPOLOGY_ID, e1, e2);

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly preserves alive executors")
    void testScheduleTopologiesPreservesAliveExecutors() {
        ExecutorDetails alive = executor(1, 1);
        ExecutorDetails pending = executor(2, 2);

        WorkerSlot aliveSlot = slot("node-a", 6700);
        WorkerSlot newSlot = slot("node-b", 6700);

        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existing);
        when(existing.getExecutorToSlot())
                .thenReturn(assignment(alive, aliveSlot));

        configureTopology(
                executorSet(alive, pending),
                2,
                Collections.singletonList(newSlot));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster).assign(
                eq(newSlot),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(pending)));

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly skips fully assigned topology")
    void testScheduleTopologiesFullyAssigned() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("node-a", 6700);

        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existing);
        when(existing.getExecutorToSlot())
                .thenReturn(assignment(e1, s1));

        configureTopology(
                executorSet(e1),
                1,
                Collections.singletonList(slot("node-b", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly skips when alive workers meet requested count")
    void testScheduleTopologiesAliveWorkersMeetRequestedCount() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot aliveSlot = slot("node-a", 6700);

        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existing);
        when(existing.getExecutorToSlot())
                .thenReturn(assignment(e1, aliveSlot));

        configureTopology(
                executorSet(e1, e2),
                1,
                Collections.singletonList(slot("node-b", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly skips when all executors are alive")
    void testScheduleTopologiesAllExecutorsAlive() {
        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot aliveSlot = slot("node-a", 6700);

        Map<ExecutorDetails, WorkerSlot> existingMap = new HashMap<>();
        existingMap.put(e1, aliveSlot);
        existingMap.put(e2, aliveSlot);

        SchedulerAssignment existing = mock(SchedulerAssignment.class);

        when(cluster.getAssignmentById(TOPOLOGY_ID))
                .thenReturn(existing);
        when(existing.getExecutorToSlot())
                .thenReturn(existingMap);

        configureTopology(
                executorSet(e1, e2),
                2,
                Collections.singletonList(slot("node-b", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles multiple topologies")
    void testScheduleTopologiesMultipleTopologies() {
        TopologyDetails secondTopology = mock(TopologyDetails.class);

        String secondId = "topology-2";

        ExecutorDetails e1 = executor(1, 1);
        ExecutorDetails e2 = executor(2, 2);

        WorkerSlot s1 = slot("node-a", 6700);
        WorkerSlot s2 = slot("node-b", 6700);

        when(secondTopology.getId()).thenReturn(secondId);
        when(secondTopology.getName()).thenReturn("SecondTopology");
        when(secondTopology.getExecutors())
                .thenReturn(executorSet(e2));
        when(secondTopology.getNumWorkers()).thenReturn(1);

        when(topology.getExecutors())
                .thenReturn(executorSet(e1));
        when(topology.getNumWorkers()).thenReturn(1);

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(topology, secondTopology));

        when(topologies.getById(TOPOLOGY_ID))
                .thenReturn(topology);
        when(topologies.getById(secondId))
                .thenReturn(secondTopology);

        when(cluster.getAvailableSlots())
                .thenReturn(Arrays.asList(s1, s2));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(e1)));

        verify(cluster).assign(
                eq(s1),
                eq(secondId),
                eq(Collections.singletonList(e2)));

        verify(cluster, times(2)).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly skips unregistered topology but schedules registered topology")
    void testScheduleTopologiesMixedRegistration() {
        TopologyDetails unregistered = mock(TopologyDetails.class);

        when(unregistered.getId()).thenReturn("missing-topology");

        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("node-a", 6700);

        configureTopology(
                executorSet(e1),
                1,
                Collections.singletonList(s1));

        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(unregistered, topology));

        when(topologies.getById("missing-topology"))
                .thenReturn(null);

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(e1)));

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly distributes many executors without loss")
    void testScheduleTopologiesManyExecutors() {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 100; i++) {
            executors.add(executor(i, i));
        }

        List<WorkerSlot> slots = Arrays.asList(
                slot("node-a", 6700),
                slot("node-b", 6700),
                slot("node-c", 6700),
                slot("node-d", 6700));

        configureTopology(executors, 4, slots);

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, times(4)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                anyList());

        assertEquals(executors, captureAssignedExecutors());
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly balances executor counts across workers")
    void testScheduleTopologiesBalancedDistribution() {
        Set<ExecutorDetails> executors = new HashSet<>();

        for (int i = 1; i <= 10; i++) {
            executors.add(executor(i, i));
        }

        configureTopology(
                executors,
                3,
                Arrays.asList(
                        slot("node-a", 6700),
                        slot("node-b", 6700),
                        slot("node-c", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> captor =
                ArgumentCaptor.forClass(List.class);

        verify(cluster, times(3)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                captor.capture());

        List<Integer> sizes = captor.getAllValues()
                .stream()
                .map(List::size)
                .sorted()
                .collect(Collectors.toList());

        assertEquals(Arrays.asList(3, 3, 4), sizes);
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles more workers than executors")
    void testScheduleTopologiesMoreWorkersThanExecutors() {
        ExecutorDetails e1 = executor(1, 1);

        configureTopology(
                executorSet(e1),
                3,
                Arrays.asList(
                        slot("node-a", 6700),
                        slot("node-b", 6700),
                        slot("node-c", 6700)));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, times(1)).assign(
                any(WorkerSlot.class),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(e1)));
    }

    @Test
    @DisplayName("scheduleTopologiesEvenly handles extreme executor task values")
    void testScheduleTopologiesExtremeTaskValues() {
        ExecutorDetails low =
                executor(Integer.MIN_VALUE, Integer.MIN_VALUE);
        ExecutorDetails high =
                executor(Integer.MAX_VALUE, Integer.MAX_VALUE);
        ExecutorDetails middle = executor(0, 0);

        WorkerSlot s1 = slot("node-a", 6700);

        configureTopology(
                executorSet(high, middle, low),
                1,
                Collections.singletonList(s1));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq(TOPOLOGY_ID),
                eq(Arrays.asList(low, middle, high)));
    }

    // ============================================================
    // schedule()
    // ============================================================

    @Test
    @DisplayName("schedule delegates to scheduleTopologiesEvenly")
    void testScheduleDelegates() {
        ExecutorDetails e1 = executor(1, 1);
        WorkerSlot s1 = slot("node-a", 6700);

        configureTopology(
                executorSet(e1),
                1,
                Collections.singletonList(s1));

        scheduler.schedule(topologies, cluster);

        verify(cluster).assign(
                eq(s1),
                eq(TOPOLOGY_ID),
                eq(Collections.singletonList(e1)));
    }

    @Test
    @DisplayName("schedule handles null topologies")
    void testScheduleNullTopologies() {
        assertDoesNotThrow(() -> scheduler.schedule(null, cluster));

        verifyNoInteractions(cluster);
    }

    @Test
    @DisplayName("schedule handles null cluster")
    void testScheduleNullCluster() {
        assertDoesNotThrow(() -> scheduler.schedule(topologies, null));

        verifyNoInteractions(topologies);
    }

    @Test
    @DisplayName("schedule handles both arguments null")
    void testScheduleBothNull() {
        assertDoesNotThrow(() -> scheduler.schedule(null, null));
    }

    @Test
    @DisplayName("schedule performs no assignment when no topology needs scheduling")
    void testScheduleNoTopologyNeedsScheduling() {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Collections.emptyList());

        scheduler.schedule(topologies, cluster);

        verify(cluster, never()).assign(
                any(WorkerSlot.class),
                anyString(),
                anyList());
    }

    // ============================================================
    // prepare()
    // ============================================================

    @Test
    @DisplayName("prepare accepts null configuration and registry")
    void testPrepareNullArguments() {
        assertDoesNotThrow(() -> scheduler.prepare(null, null));
    }

    @Test
    @DisplayName("prepare accepts empty configuration")
    void testPrepareEmptyConfiguration() {
        Map<String, Object> conf = Collections.emptyMap();
        StormMetricsRegistry registry = mock(StormMetricsRegistry.class);

        assertDoesNotThrow(() -> scheduler.prepare(conf, registry));

        verifyNoInteractions(registry);
    }

    @Test
    @DisplayName("prepare accepts populated configuration without modifying it")
    void testPreparePopulatedConfiguration() {
        Map<String, Object> conf = new HashMap<>();
        conf.put("storm.local.hostname", "localhost");
        conf.put("topology.workers", 3);

        Map<String, Object> original = new HashMap<>(conf);

        StormMetricsRegistry registry = mock(StormMetricsRegistry.class);

        scheduler.prepare(conf, registry);

        assertEquals(original, conf);
        verifyNoInteractions(registry);
    }

    @Test
    @DisplayName("prepare can be invoked repeatedly")
    void testPrepareRepeatedCalls() {
        StormMetricsRegistry registry = mock(StormMetricsRegistry.class);
        Map<String, Object> conf = new HashMap<>();

        assertDoesNotThrow(() -> {
            scheduler.prepare(conf, registry);
            scheduler.prepare(conf, registry);
            scheduler.prepare(null, null);
        });

        verifyNoInteractions(registry);
    }

    // ============================================================
    // config()
    // ============================================================

    @Test
    @DisplayName("config returns a non-null map")
    void testConfigNonNull() {
        assertNotNull(scheduler.config());
    }

    @Test
    @DisplayName("config returns an empty map")
    void testConfigEmpty() {
        Map<String, Map<String, Double>> config = scheduler.config();

        assertTrue(config.isEmpty());
        assertEquals(Collections.emptyMap(), config);
    }

    @Test
    @DisplayName("config returns an unmodifiable map")
    void testConfigUnmodifiable() {
        Map<String, Map<String, Double>> config = scheduler.config();

        assertThrows(UnsupportedOperationException.class,
                () -> config.put("test", Collections.emptyMap()));
    }

    @Test
    @DisplayName("config remains empty after prepare")
    void testConfigAfterPrepare() {
        Map<String, Object> conf = new HashMap<>();
        conf.put("topology.workers", 5);

        scheduler.prepare(conf, null);

        assertTrue(scheduler.config().isEmpty());
    }

    @Test
    @DisplayName("config is consistent across repeated calls")
    void testConfigRepeatedCalls() {
        Map<String, Map<String, Double>> first = scheduler.config();
        Map<String, Map<String, Double>> second = scheduler.config();

        assertEquals(first, second);
        assertTrue(first.isEmpty());
        assertTrue(second.isEmpty());
    }

    @Test
    @DisplayName("config is empty for different scheduler instances")
    void testConfigDifferentInstances() {
        EvenScheduler anotherScheduler = new EvenScheduler();

        assertEquals(scheduler.config(), anotherScheduler.config());
        assertTrue(anotherScheduler.config().isEmpty());
    }
}
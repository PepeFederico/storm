package org.apache.storm.scheduler.evenscheduler.llm.c0.guided;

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
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/** Tests for all six public methods of EvenScheduler. */
class EvenSchedulerLLMGuidedP1V0Test {
    private static final String ID = "topology-1";

    private static WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private static ExecutorDetails executor(int task) {
        return new ExecutorDetails(task, task);
    }

    private static Cluster clusterWithAssignment(Map<ExecutorDetails, WorkerSlot> assignments) {
        Cluster cluster = mock(Cluster.class);
        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(cluster.getAssignmentById(ID)).thenReturn(assignment);
        when(assignment.getExecutorToSlot()).thenReturn(assignments);
        return cluster;
    }

    private static TopologyDetails topology(int workers, ExecutorDetails... executors) {
        TopologyDetails topology = mock(TopologyDetails.class);
        when(topology.getId()).thenReturn(ID);
        when(topology.getName()).thenReturn("test-topology");
        when(topology.getNumWorkers()).thenReturn(workers);
        when(topology.getExecutors()).thenReturn(new HashSet<>(Arrays.asList(executors)));
        return topology;
    }

    private static void needsScheduling(Cluster cluster, TopologyDetails... topologies) {
        when(cluster.needsSchedulingTopologies()).thenReturn(Arrays.asList(topologies));
    }

    @Test
    void sortSlotsInterleavesNodesByDescendingCapacityAndAscendingPort() {
        WorkerSlot a0 = slot("a", 6700);
        WorkerSlot a1 = slot("a", 6701);
        WorkerSlot b0 = slot("b", 6700);
        WorkerSlot b1 = slot("b", 6701);
        WorkerSlot b2 = slot("b", 6702);
        WorkerSlot c0 = slot("c", 6700);
        List<WorkerSlot> input = new ArrayList<>(Arrays.asList(a1, b2, c0, b0, a0, b1));

        assertEquals(Arrays.asList(b0, a0, c0, b1, a1, b2), EvenScheduler.sortSlots(input));
        assertEquals(6, input.size(), "Sorting must not remove input slots");
    }

    @Test
    void sortSlotsReturnsNullForNullOrEmptyInput() {
        assertNull(EvenScheduler.sortSlots(null));
        assertNull(EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    void sortSlotsHandlesSingleSlotAndEqualSizedNodes() {
        WorkerSlot only = slot("one", 6700);
        assertEquals(Collections.singletonList(only),
                EvenScheduler.sortSlots(Collections.singletonList(only)));
        WorkerSlot a = slot("a", 6701);
        WorkerSlot b = slot("b", 6700);
        assertEquals(Arrays.asList(a, b), EvenScheduler.sortSlots(Arrays.asList(b, a)));
    }

    @Test
    void sortSlotsRejectsNullSlot() {
        assertThrows(NullPointerException.class,
                () -> EvenScheduler.sortSlots(Arrays.asList(slot("a", 6700), null)));
    }

    @Test
    void getAliveAssignedWorkerSlotExecutorsGroupsExecutorsBySlot() {
        WorkerSlot first = slot("a", 6700);
        WorkerSlot second = slot("b", 6701);
        ExecutorDetails e1 = executor(1);
        ExecutorDetails e2 = executor(2);
        ExecutorDetails e3 = executor(3);
        Map<ExecutorDetails, WorkerSlot> assignments = new HashMap<>();
        assignments.put(e1, first);
        assignments.put(e2, first);
        assignments.put(e3, second);
        Cluster cluster = clusterWithAssignment(assignments);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, ID);

        assertEquals(2, result.size());
        assertEquals(new HashSet<>(Arrays.asList(e1, e2)), new HashSet<>(result.get(first)));
        assertEquals(Collections.singletonList(e3), result.get(second));
        verify(cluster).getAssignmentById(ID);
    }

    @Test
    void getAliveAssignedWorkerSlotExecutorsReturnsEmptyForEmptyAssignment() {
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        assertTrue(EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, ID).isEmpty());
    }

    @Test
    void getAliveAssignedWorkerSlotExecutorsPropagatesClusterFailure() {
        Cluster cluster = mock(Cluster.class);
        IllegalStateException failure = new IllegalStateException("lookup failed");
        when(cluster.getAssignmentById(ID)).thenThrow(failure);
        assertSame(failure, assertThrows(IllegalStateException.class,
                () -> EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, ID)));
    }

    @Test
    void scheduleTopologiesEvenlyDistributesExecutorsRoundRobin() {
        ExecutorDetails e1 = executor(1);
        ExecutorDetails e2 = executor(2);
        ExecutorDetails e3 = executor(3);
        ExecutorDetails e4 = executor(4);
        WorkerSlot a = slot("a", 6700);
        WorkerSlot b = slot("b", 6700);
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        when(cluster.getAvailableSlots()).thenReturn(Arrays.asList(b, a));
        needsScheduling(cluster, topology(2, e1, e2, e3, e4));

        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> executors = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<WorkerSlot> slots = ArgumentCaptor.forClass(WorkerSlot.class);
        verify(cluster, times(2)).assign(slots.capture(), eq(ID), executors.capture());
        Map<WorkerSlot, Set<ExecutorDetails>> actual = new HashMap<>();
        for (int i = 0; i < slots.getAllValues().size(); i++) {
            actual.put(slots.getAllValues().get(i), new HashSet<>(executors.getAllValues().get(i)));
        }
        assertEquals(new HashSet<>(Arrays.asList(e1, e3)), actual.get(a));
        assertEquals(new HashSet<>(Arrays.asList(e2, e4)), actual.get(b));
    }

    @Test
    void scheduleTopologiesEvenlyDoesNothingWhenNoTopologyNeedsScheduling() {
        Cluster cluster = mock(Cluster.class);
        needsScheduling(cluster);
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyList());
    }

    @Test
    void scheduleTopologiesEvenlyDoesNotAssignWhenNoSlotsAvailable() {
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        when(cluster.getAvailableSlots()).thenReturn(Collections.emptyList());
        needsScheduling(cluster, topology(1, executor(1)));
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyList());
    }

    @Test
    void scheduleTopologiesEvenlyCapsWorkersAtAvailableSlots() {
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        WorkerSlot only = slot("a", 6700);
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(only));
        ExecutorDetails e1 = executor(1);
        ExecutorDetails e2 = executor(2);
        needsScheduling(cluster, topology(10, e1, e2));
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> captor = ArgumentCaptor.forClass(List.class);
        verify(cluster).assign(eq(only), eq(ID), captor.capture());
        assertEquals(new HashSet<>(Arrays.asList(e1, e2)), new HashSet<>(captor.getValue()));
    }

    @Test
    void scheduleTopologiesEvenlyPreservesAliveExecutorsAndAssignsOnlyMissingOnes() {
        WorkerSlot alive = slot("a", 6700);
        WorkerSlot free = slot("b", 6700);
        ExecutorDetails existing = executor(1);
        ExecutorDetails missing = executor(2);
        Cluster cluster = clusterWithAssignment(Collections.singletonMap(existing, alive));
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(free));
        needsScheduling(cluster, topology(2, existing, missing));
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster).assign(eq(free), eq(ID), eq(Collections.singletonList(missing)));
        verify(cluster, times(1)).assign(any(WorkerSlot.class), eq(ID), anyList());
    }

    @Test
    void scheduleTopologiesEvenlyDoesNotReassignWhenWorkerQuotaAlreadyFilled() {
        WorkerSlot alive = slot("a", 6700);
        WorkerSlot free = slot("b", 6700);
        ExecutorDetails existing = executor(1);
        Cluster cluster = clusterWithAssignment(Collections.singletonMap(existing, alive));
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(free));
        needsScheduling(cluster, topology(1, existing));
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyList());
    }

    @Test
    void scheduleTopologiesEvenlyDoesNotAssignForZeroRequestedWorkers() {
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(slot("a", 6700)));
        needsScheduling(cluster, topology(0, executor(1)));
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyList());
    }

    @Test
    void scheduleTopologiesEvenlyPropagatesAssignmentFailure() {
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(slot("a", 6700)));
        needsScheduling(cluster, topology(1, executor(1)));
        doThrow(new IllegalStateException("assignment failed"))
                .when(cluster).assign(any(WorkerSlot.class), eq(ID), anyList());
        assertThrows(IllegalStateException.class,
                () -> EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster));
    }

    @Test
    void prepareIsNoOpIncludingWithNullArguments() {
        EvenScheduler scheduler = new EvenScheduler();
        assertDoesNotThrow(() -> scheduler.prepare(Collections.singletonMap("key", "value"),
                mock(StormMetricsRegistry.class)));
        assertDoesNotThrow(() -> scheduler.prepare(null, null));
    }

    @Test
    void scheduleDelegatesToSchedulingLogic() {
        EvenScheduler scheduler = new EvenScheduler();
        Cluster cluster = clusterWithAssignment(Collections.emptyMap());
        WorkerSlot free = slot("a", 6700);
        ExecutorDetails e = executor(1);
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(free));
        needsScheduling(cluster, topology(1, e));
        scheduler.schedule(mock(Topologies.class), cluster);
        verify(cluster).assign(eq(free), eq(ID), eq(Collections.singletonList(e)));
    }

    @Test
    void scheduleWithNoPendingTopologiesIsNoOp() {
        Cluster cluster = mock(Cluster.class);
        needsScheduling(cluster);
        new EvenScheduler().schedule(mock(Topologies.class), cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyList());
    }

    @Test
    void schedulePropagatesClusterFailure() {
        Cluster cluster = mock(Cluster.class);
        when(cluster.needsSchedulingTopologies()).thenThrow(new IllegalStateException("unavailable"));
        assertThrows(IllegalStateException.class,
                () -> new EvenScheduler().schedule(mock(Topologies.class), cluster));
    }

    @Test
    void configIsEmptyAndImmutable() {
        Map<String, Map<String, Double>> config = new EvenScheduler().config();
        assertNotNull(config);
        assertTrue(config.isEmpty());
        assertThrows(UnsupportedOperationException.class,
                () -> config.put("unexpected", Collections.singletonMap("x", 1.0)));
    }
}

package org.apache.storm.scheduler.evenscheduler.llm.c0.zeroshot;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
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

/** Tests for all public entry points of {@link EvenScheduler}. */
class EvenSchedulerLLMZeroShotP2FinalTest {

    private static WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private static ExecutorDetails executor(int task) {
        return new ExecutorDetails(task, task);
    }

    @Test
    void sortSlotsReturnsNullForNullOrEmptyInput() {
        assertNull(EvenScheduler.sortSlots(null));
        assertNull(EvenScheduler.sortSlots(Collections.emptyList()));
    }

    @Test
    void sortSlotsInterleavesNodesByDescendingSlotCountAndAscendingPort() {
        WorkerSlot a1 = slot("a", 6701);
        WorkerSlot a0 = slot("a", 6700);
        WorkerSlot b2 = slot("b", 6702);
        WorkerSlot b0 = slot("b", 6700);
        WorkerSlot b1 = slot("b", 6701);
        WorkerSlot c0 = slot("c", 6700);
        List<WorkerSlot> input = new ArrayList<>(Arrays.asList(a1, b2, c0, b1, a0, b0));

        assertEquals(Arrays.asList(b0, a0, c0, b1, a1, b2), EvenScheduler.sortSlots(input));
        assertEquals(6, input.size(), "Sorting must not remove input elements");
    }

    @Test
    void sortSlotsHandlesSingleSlotAndOrdersPortsWithinOneNode() {
        WorkerSlot only = slot("node", 7000);
        assertEquals(Collections.singletonList(only),
                EvenScheduler.sortSlots(Collections.singletonList(only)));
        assertEquals(Arrays.asList(slot("node", 6700), slot("node", 6701), slot("node", 6702)),
                EvenScheduler.sortSlots(Arrays.asList(slot("node", 6702),
                        slot("node", 6700), slot("node", 6701))));
    }

    @Test
    void getAliveAssignedWorkerSlotExecutorsReversesExistingAssignment() {
        Cluster cluster = mock(Cluster.class);
        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        WorkerSlot first = slot("node-a", 6700);
        WorkerSlot second = slot("node-b", 6701);
        ExecutorDetails e1 = executor(1);
        ExecutorDetails e2 = executor(2);
        ExecutorDetails e3 = executor(3);
        Map<ExecutorDetails, WorkerSlot> assigned = new HashMap<>();
        assigned.put(e1, first);
        assigned.put(e2, first);
        assigned.put(e3, second);
        when(cluster.getAssignmentById("topology")).thenReturn(assignment);
        when(assignment.getExecutorToSlot()).thenReturn(assigned);

        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, "topology");

        assertEquals(2, result.size());
        assertEquals(new HashSet<>(Arrays.asList(e1, e2)), new HashSet<>(result.get(first)));
        assertEquals(Collections.singletonList(e3), result.get(second));
        verify(cluster).getAssignmentById("topology");
    }

    @Test
    void getAliveAssignedWorkerSlotExecutorsHandlesMissingAssignment() {
        Cluster cluster = mock(Cluster.class);
        when(cluster.getAssignmentById("missing")).thenReturn(null);
        assertTrue(EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, "missing").isEmpty());
    }

    @Test
    void scheduleTopologiesEvenlyDistributesExecutorsRoundRobinOverSortedSlots() {
        Cluster cluster = mock(Cluster.class);
        Topologies topologies = mock(Topologies.class);
        TopologyDetails topology = mock(TopologyDetails.class);
        WorkerSlot a = slot("a", 6700);
        WorkerSlot b = slot("b", 6700);
        ExecutorDetails e1 = executor(1);
        ExecutorDetails e2 = executor(2);
        ExecutorDetails e3 = executor(3);
        ExecutorDetails e4 = executor(4);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.singletonList(topology));
        when(topology.getId()).thenReturn("topology");
        when(topology.getNumWorkers()).thenReturn(2);
        when(topology.getExecutors()).thenReturn(new HashSet<>(Arrays.asList(e4, e2, e1, e3)));
        when(cluster.getAvailableSlots()).thenReturn(Arrays.asList(b, a));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        ArgumentCaptor<WorkerSlot> slots = ArgumentCaptor.forClass(WorkerSlot.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<ExecutorDetails>> executors = ArgumentCaptor.forClass(List.class);
        verify(cluster, times(2)).assign(slots.capture(), eq("topology"), executors.capture());
        Map<WorkerSlot, Set<ExecutorDetails>> actual = new HashMap<>();
        for (int i = 0; i < slots.getAllValues().size(); i++) {
            actual.put(slots.getAllValues().get(i), new HashSet<>(executors.getAllValues().get(i)));
        }
        assertEquals(new HashSet<>(Arrays.asList(e1, e3)), actual.get(a));
        assertEquals(new HashSet<>(Arrays.asList(e2, e4)), actual.get(b));
    }

    @Test
    void scheduleTopologiesEvenlyPreservesAliveExecutorsAndOnlyAssignsMissingOnes() {
        Cluster cluster = mock(Cluster.class);
        TopologyDetails topology = mock(TopologyDetails.class);
        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        ExecutorDetails alive = executor(1);
        ExecutorDetails missing = executor(2);
        WorkerSlot occupied = slot("a", 6700);
        WorkerSlot free = slot("b", 6700);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.singletonList(topology));
        when(topology.getId()).thenReturn("t");
        when(topology.getNumWorkers()).thenReturn(2);
        when(topology.getExecutors()).thenReturn(new HashSet<>(Arrays.asList(alive, missing)));
        when(cluster.getAvailableSlots()).thenReturn(Collections.singletonList(free));
        when(cluster.getAssignmentById("t")).thenReturn(assignment);
        when(assignment.getExecutorToSlot()).thenReturn(Collections.singletonMap(alive, occupied));

        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);

        verify(cluster).assign(eq(free), eq("t"), eq(Collections.singletonList(missing)));
        verify(cluster, times(1)).assign(any(WorkerSlot.class), eq("t"), any());
    }

    @Test
    void scheduleTopologiesEvenlyDoesNothingWhenNoAvailableSlots() {
        Cluster cluster = mock(Cluster.class);
        TopologyDetails topology = mock(TopologyDetails.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.singletonList(topology));
        when(topology.getId()).thenReturn("t");
        when(topology.getName()).thenReturn("test-topology");
        when(topology.getNumWorkers()).thenReturn(1);
        when(topology.getExecutors()).thenReturn(Collections.singleton(executor(1)));
        when(cluster.getAvailableSlots()).thenReturn(Collections.emptyList());

        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);

        verify(cluster, never()).assign(any(WorkerSlot.class), any(String.class), any());
    }

    @Test
    void scheduleTopologiesEvenlyDoesNothingForNoTopologiesNeedingScheduling() {
        Cluster cluster = mock(Cluster.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.emptyList());
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), any(String.class), any());
        verify(cluster, never()).getAvailableSlots();
    }

    @Test
    void scheduleTopologiesEvenlyDoesNotExceedRequestedWorkerCount() {
        Cluster cluster = mock(Cluster.class);
        TopologyDetails topology = mock(TopologyDetails.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.singletonList(topology));
        when(topology.getId()).thenReturn("t");
        when(topology.getNumWorkers()).thenReturn(1);
        when(topology.getExecutors()).thenReturn(new HashSet<>(Arrays.asList(executor(1), executor(2))));
        when(cluster.getAvailableSlots()).thenReturn(Arrays.asList(slot("a", 6700), slot("b", 6700)));
        EvenScheduler.scheduleTopologiesEvenly(mock(Topologies.class), cluster);
        verify(cluster, times(1)).assign(any(WorkerSlot.class), eq("t"), any());
    }

    @Test
    void scheduleDelegatesToEvenScheduling() {
        EvenScheduler scheduler = new EvenScheduler();
        Cluster cluster = mock(Cluster.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.emptyList());
        scheduler.schedule(mock(Topologies.class), cluster);
        verify(cluster).needsSchedulingTopologies();
    }

    @Test
    void prepareAcceptsConfigurationAndMetricsWithoutSideEffects() {
        EvenScheduler scheduler = new EvenScheduler();
        StormMetricsRegistry metrics = mock(StormMetricsRegistry.class);
        Map<String, Object> config = new HashMap<>();
        config.put("key", "value");
        assertDoesNotThrow(() -> scheduler.prepare(config, metrics));
        assertDoesNotThrow(() -> scheduler.prepare(null, null));
        assertEquals("value", config.get("key"));
        verifyNoInteractions(metrics);
    }

    @Test
    void configReturnsAnEmptyMap() {
        EvenScheduler scheduler = new EvenScheduler();
        Map<String, Map<String, Double>> config = scheduler.config();
        assertNotNull(config);
        assertTrue(config.isEmpty());
        assertEquals(Collections.emptyMap(), config);
    }
}

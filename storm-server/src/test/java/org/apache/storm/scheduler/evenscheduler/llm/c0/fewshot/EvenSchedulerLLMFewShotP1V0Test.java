package org.apache.storm.scheduler.evenscheduler.llm.c0.fewshot;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.storm.metric.StormMetricsRegistry;
import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

/** Unit tests for every public method of {@link EvenScheduler}. */
class EvenSchedulerLLMFewShotP1V0Test {
    private EvenScheduler scheduler;
    private Cluster cluster;
    private Topologies topologies;

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
    }

    private static WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private static List<ExecutorDetails> executors(int count) {
        return IntStream.rangeClosed(1, count)
                .mapToObj(i -> new ExecutorDetails(i, i))
                .collect(Collectors.toList());
    }

    private static TopologyDetails topology(String id, int workers, List<ExecutorDetails> executors) {
        TopologyDetails topology = mock(TopologyDetails.class);
        when(topology.getId()).thenReturn(id);
        when(topology.getNumWorkers()).thenReturn(workers);
        when(topology.getExecutors()).thenReturn(new HashSet<>(executors));
        return topology;
    }

    private void schedulingRequired(TopologyDetails... required) {
        when(cluster.needsSchedulingTopologies()).thenReturn(Arrays.asList(required));
    }

    private void available(WorkerSlot... slots) {
        when(cluster.getAvailableSlots()).thenReturn(Arrays.asList(slots));
    }

    private static Map<ExecutorDetails, WorkerSlot> assignmentMap(
            List<ExecutorDetails> executors, WorkerSlot slot) {
        Map<ExecutorDetails, WorkerSlot> result = new HashMap<>();
        for (ExecutorDetails executor : executors) {
            result.put(executor, slot);
        }
        return result;
    }

    private record RecordedAssignments(List<WorkerSlot> slots, List<Collection<ExecutorDetails>> batches) {

        Map<ExecutorDetails, WorkerSlot> byExecutor() {
                Map<ExecutorDetails, WorkerSlot> result = new HashMap<>();
                for (int i = 0; i < slots.size(); i++) {
                    for (ExecutorDetails executor : batches.get(i)) {
                        assertNull(result.put(executor, slots.get(i)), "Executor assigned more than once");
                    }
                }
                return result;
            }
        }

    private RecordedAssignments captureAssignments(String topologyId, int expectedCalls) {
        ArgumentCaptor<WorkerSlot> slotCaptor = ArgumentCaptor.forClass(WorkerSlot.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<ExecutorDetails>> executorCaptor =
                ArgumentCaptor.forClass(Collection.class);
        verify(cluster, times(expectedCalls))
                .assign(slotCaptor.capture(), eq(topologyId), executorCaptor.capture());
        return new RecordedAssignments(slotCaptor.getAllValues(), executorCaptor.getAllValues());
    }

    // TC-SCH-MT-01: sortSlots handles absent and empty input.
    @Test
    @DisplayName("TC-SCH-MT-01: sortSlots returns null for null or empty slots")
    void testSortSlotsNullAndEmpty() {
        assertNull(EvenScheduler.sortSlots(null));
        assertNull(EvenScheduler.sortSlots(Collections.emptyList()));
    }

    // TC-SCH-MT-02: interleave by supervisor capacity, with ascending ports.
    @Test
    @DisplayName("TC-SCH-MT-02: sortSlots interleaves nodes by descending capacity")
    void testSortSlotsUnequalSupervisors() {
        List<WorkerSlot> input = Arrays.asList(
                slot("sup-1", 6702), slot("sup-3", 6703), slot("sup-2", 6704),
                slot("sup-3", 6701), slot("sup-2", 6700), slot("sup-1", 6700),
                slot("sup-3", 6700), slot("sup-2", 6702), slot("sup-1", 6701),
                slot("sup-2", 6703), slot("sup-3", 6702), slot("sup-2", 6701));
        List<WorkerSlot> expected = Arrays.asList(
                slot("sup-2", 6700), slot("sup-3", 6700), slot("sup-1", 6700),
                slot("sup-2", 6701), slot("sup-3", 6701), slot("sup-1", 6701),
                slot("sup-2", 6702), slot("sup-3", 6702), slot("sup-1", 6702),
                slot("sup-2", 6703), slot("sup-3", 6703), slot("sup-2", 6704));
        List<WorkerSlot> sorted = EvenScheduler.sortSlots(input);
        assertEquals(expected, sorted);
        assertEquals(12, new HashSet<>(sorted).size());
        assertEquals(12, input.size(), "Input list must not be structurally modified");
    }

    // TC-SCH-MT-03: equal-size groups use lexicographic node order from TreeMap.
    @Test
    @DisplayName("TC-SCH-MT-03: sortSlots uses deterministic node order for equal capacities")
    void testSortSlotsEqualSupervisors() {
        assertEquals(Arrays.asList(slot("a", 6700), slot("b", 6700),
                        slot("a", 6701), slot("b", 6702)),
                EvenScheduler.sortSlots(Arrays.asList(slot("b", 6702), slot("a", 6701),
                        slot("b", 6700), slot("a", 6700))));
        assertEquals(Collections.singletonList(slot("only", 7000)),
                EvenScheduler.sortSlots(Collections.singletonList(slot("only", 7000))));
    }

    // TC-SCH-MT-04: reverse a preexisting executor-to-slot assignment.
    @Test
    @DisplayName("TC-SCH-MT-04: getAliveAssignedWorkerSlotExecutors groups executors by slot")
    void testGetAliveAssignedWorkerSlotExecutors() {
        List<ExecutorDetails> exec = executors(3);
        WorkerSlot a = slot("sup-a", 6700);
        WorkerSlot b = slot("sup-b", 6701);
        Map<ExecutorDetails, WorkerSlot> mapping = new LinkedHashMap<>();
        mapping.put(exec.get(0), a);
        mapping.put(exec.get(1), b);
        mapping.put(exec.get(2), a);
        SchedulerAssignment existing = mock(SchedulerAssignment.class);
        when(cluster.getAssignmentById("topo-1")).thenReturn(existing);
        when(existing.getExecutorToSlot()).thenReturn(mapping);

        Map<WorkerSlot, List<ExecutorDetails>> alive =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, "topo-1");

        assertEquals(Set.of(a, b), alive.keySet());
        assertEquals(Set.of(exec.get(0), exec.get(2)), new HashSet<>(alive.get(a)));
        assertEquals(Collections.singleton(exec.get(1)), new HashSet<>(alive.get(b)));
        verify(cluster).getAssignmentById("topo-1");
    }

    // TC-SCH-MT-05: null assignment is passed to reverseMap as implemented.
    @Test
    @DisplayName("TC-SCH-MT-05: getAliveAssignedWorkerSlotExecutors handles no assignment")
    void testGetAliveAssignedWorkerSlotExecutorsNoAssignment() {
        when(cluster.getAssignmentById("missing")).thenReturn(null);
        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, "missing");
        assertTrue(result.isEmpty());
    }

    // TC-SCH-MT-06: round-robin assignment and executor uniqueness.
    @ParameterizedTest(name = "TC-SCH-MT-06 [workers={0}, executors={1}, expectedSlots={2}]")
    @CsvSource({"1, 5, 1", "2, 5, 2", "3, 7, 3", "10, 7, 3"})
    @DisplayName("TC-SCH-MT-06: schedule assigns all executors evenly within slot capacity")
    void testScheduleRoundRobinParameterized(int workers, int executorCount, int expectedSlots) {
        String id = "topo-rr";
        List<ExecutorDetails> exec = executors(executorCount);
        TopologyDetails topology = topology(id, workers, exec);
        WorkerSlot s1 = slot("sup-1", 6700);
        WorkerSlot s2 = slot("sup-2", 6700);
        WorkerSlot s3 = slot("sup-3", 6700);
        schedulingRequired(topology);
        available(s3, s1, s2);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        RecordedAssignments assigned = captureAssignments(id, expectedSlots);
        assertEquals(expectedSlots, new HashSet<>(assigned.slots).size());
        assertTrue(Set.of(s1, s2, s3).containsAll(assigned.slots));
        assertEquals(new HashSet<>(exec), assigned.byExecutor().keySet());
        int min = assigned.batches.stream().mapToInt(Collection::size).min().orElse(0);
        int max = assigned.batches.stream().mapToInt(Collection::size).max().orElse(0);
        assertTrue(max - min <= 1, "Round robin must balance batch sizes");
        List<WorkerSlot> sorted = EvenScheduler.sortSlots(Arrays.asList(s3, s1, s2));
        Map<ExecutorDetails, WorkerSlot> actual = assigned.byExecutor();
        for (int i = 0; i < exec.size(); i++) {
            assertEquals(sorted.get(i % expectedSlots), actual.get(exec.get(i)));
        }
    }

    // TC-SCH-MT-07: zero available slots is a no-op, even with pending executors.
    @Test
    @DisplayName("TC-SCH-MT-07: schedule does not assign when no slots are available")
    void testScheduleNoAvailableSlots() {
        TopologyDetails topology = topology("topo-empty", 2, executors(4));
        schedulingRequired(topology);
        available();
        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyCollection());
    }

    // TC-SCH-MT-08: previously alive executors must not be scheduled again.
    @Test
    @DisplayName("TC-SCH-MT-08: schedule preserves alive assignments and assigns only missing executors")
    void testSchedulePartialExistingAssignment() {
        String id = "topo-partial";
        List<ExecutorDetails> exec = executors(5);
        WorkerSlot aliveSlot = slot("sup-old", 6700);
        WorkerSlot newSlot = slot("sup-new", 6701);
        SchedulerAssignment existing = mock(SchedulerAssignment.class);
        when(existing.getExecutorToSlot()).thenReturn(assignmentMap(exec.subList(0, 2), aliveSlot));
        when(cluster.getAssignmentById(id)).thenReturn(existing);
        schedulingRequired(topology(id, 2, exec));
        available(newSlot);

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        RecordedAssignments assigned = captureAssignments(id, 1);
        assertEquals(Collections.singletonList(newSlot), assigned.slots);
        assertEquals(new HashSet<>(exec.subList(2, 5)), assigned.byExecutor().keySet());
    }

    // TC-SCH-MT-09: existing worker count already satisfies requested workers.
    @Test
    @DisplayName("TC-SCH-MT-09: no additional slot when alive workers meet worker limit")
    void testScheduleNoAdditionalWorkersRequired() {
        String id = "topo-full";
        List<ExecutorDetails> exec = executors(4);
        SchedulerAssignment existing = mock(SchedulerAssignment.class);
        when(existing.getExecutorToSlot()).thenReturn(assignmentMap(exec.subList(0, 2), slot("old", 6700)));
        when(cluster.getAssignmentById(id)).thenReturn(existing);
        schedulingRequired(topology(id, 1, exec));
        available(slot("new", 6701));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyCollection());
    }

    // TC-SCH-MT-10: no missing executors, so no new assignments are made.
    @Test
    @DisplayName("TC-SCH-MT-10: no assignment when all executors are already alive")
    void testScheduleAllExecutorsAlive() {
        String id = "topo-alive";
        List<ExecutorDetails> exec = executors(3);
        SchedulerAssignment existing = mock(SchedulerAssignment.class);
        when(existing.getExecutorToSlot()).thenReturn(assignmentMap(exec, slot("old", 6700)));
        when(cluster.getAssignmentById(id)).thenReturn(existing);
        schedulingRequired(topology(id, 2, exec));
        available(slot("new", 6701));

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyCollection());
    }

    // TC-SCH-MT-11: each topology is scheduled independently.
    @Test
    @DisplayName("TC-SCH-MT-11: scheduleTopologiesEvenly schedules multiple topologies")
    void testScheduleTopologiesEvenlyMultipleTopologies() {
        List<ExecutorDetails> first = executors(2);
        List<ExecutorDetails> second = executors(4);
        WorkerSlot s = slot("sup", 6700);
        schedulingRequired(topology("topo-a", 1, first), topology("topo-b", 1, second));
        available(s);

        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);

        assertEquals(new HashSet<>(first), captureAssignments("topo-a", 1).byExecutor().keySet());
        assertEquals(new HashSet<>(second), captureAssignments("topo-b", 1).byExecutor().keySet());
    }

    // TC-SCH-MT-12: no topologies requiring scheduling.
    @Test
    @DisplayName("TC-SCH-MT-12: scheduleTopologiesEvenly is a no-op for no pending topologies")
    void testScheduleTopologiesEvenlyNoPendingTopologies() {
        schedulingRequired();
        assertDoesNotThrow(() -> EvenScheduler.scheduleTopologiesEvenly(topologies, cluster));
        verify(cluster, never()).getAvailableSlots();
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyCollection());
    }

    // TC-SCH-MT-13: zero executors must not trigger an assignment.
    @Test
    @DisplayName("TC-SCH-MT-13: no assignment for topology with zero executors")
    void testScheduleZeroExecutors() {
        schedulingRequired(topology("topo-zero", 2, Collections.emptyList()));
        available(slot("sup", 6700));
        EvenScheduler.scheduleTopologiesEvenly(topologies, cluster);
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyCollection());
    }

    // TC-SCH-MT-14: prepare is intentionally a no-op.
    @Test
    @DisplayName("TC-SCH-MT-14: prepare accepts configuration and registry without side effects")
    void testPrepare() {
        StormMetricsRegistry registry = mock(StormMetricsRegistry.class);
        Map<String, Object> conf = new HashMap<>();
        conf.put("key", "value");
        assertDoesNotThrow(() -> scheduler.prepare(conf, registry));
        assertDoesNotThrow(() -> scheduler.prepare(null, null));
        assertEquals("value", conf.get("key"));
        verifyNoInteractions(registry);
    }

    // TC-SCH-MT-15: config is empty and immutable.
    @Test
    @DisplayName("TC-SCH-MT-15: config returns an empty immutable map")
    void testConfig() {
        Map<String, Map<String, Double>> config = scheduler.config();
        assertNotNull(config);
        assertTrue(config.isEmpty());
        assertThrows(UnsupportedOperationException.class,
                () -> config.put("topology", Collections.singletonMap("weight", 1.0)));
    }
}

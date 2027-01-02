package org.apache.storm.scheduler.evenscheduler.llm.c4.zeroshot;

import org.apache.storm.metric.StormMetricsRegistry;
import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.mockito.ArgumentCaptor;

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

public class EvenSchedulerC4LLMZeroShotP2Test {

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

    private WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    private ExecutorDetails executor(int start, int end) {
        return new ExecutorDetails(start, end);
    }

    private TopologyDetails topology(
            String id,
            int workers,
            ExecutorDetails... executors) {

        TopologyDetails topology = mock(TopologyDetails.class);

        when(topology.getId()).thenReturn(id);
        when(topology.getName()).thenReturn("Topology-" + id);
        when(topology.getNumWorkers()).thenReturn(workers);
        when(topology.getExecutors())
                .thenReturn(new HashSet<>(Arrays.asList(executors)));

        return topology;
    }

    private void mockExistingAssignment(
            String topologyId,
            Map<ExecutorDetails, WorkerSlot> assignment) {

        SchedulerAssignment schedulerAssignment =
                mock(SchedulerAssignment.class);

        when(schedulerAssignment.getExecutorToSlot())
                .thenReturn(assignment);

        when(cluster.getAssignmentById(topologyId))
                .thenReturn(schedulerAssignment);
    }

    private void mockEmptyAssignment(String topologyId) {
        mockExistingAssignment(topologyId, Collections.emptyMap());
    }

    private void mockScheduling(TopologyDetails... topologyDetails) {
        when(cluster.needsSchedulingTopologies())
                .thenReturn(Arrays.asList(topologyDetails));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Map<WorkerSlot, List<ExecutorDetails>> captureAssignments(
            String topologyId) {

        ArgumentCaptor<WorkerSlot> slotCaptor =
                ArgumentCaptor.forClass(WorkerSlot.class);

        ArgumentCaptor<List> executorsCaptor =
                ArgumentCaptor.forClass(List.class);

        verify(cluster, atLeastOnce()).assign(
                slotCaptor.capture(),
                eq(topologyId),
                executorsCaptor.capture());

        Map<WorkerSlot, List<ExecutorDetails>> result =
                new HashMap<>();

        for (int i = 0; i < slotCaptor.getAllValues().size(); i++) {
            WorkerSlot workerSlot = slotCaptor.getAllValues().get(i);

            List<ExecutorDetails> executors =
                    (List<ExecutorDetails>) executorsCaptor
                            .getAllValues().get(i);

            result.put(workerSlot, executors);
        }

        return result;
    }

    private Set<ExecutorDetails> allAssignedExecutors(
            Map<WorkerSlot, List<ExecutorDetails>> assignments) {

        return assignments.values()
                .stream()
                .flatMap(List::stream)
                .collect(Collectors.toSet());
    }

    // ============================================================
    // TESTS FOR sortSlots()
    // ============================================================

    @Nested
    @DisplayName("sortSlots Tests")
    class SortSlotsTests {

        @Test
        @DisplayName("Null input returns null")
        void testSortSlotsNullInput() {
            assertNull(EvenScheduler.sortSlots(null));
        }

        @Test
        @DisplayName("Empty input returns null")
        void testSortSlotsEmptyInput() {
            assertNull(EvenScheduler.sortSlots(
                    Collections.emptyList()));
        }

        @Test
        @DisplayName("Single slot remains unchanged")
        void testSortSlotsSingleSlot() {
            WorkerSlot s1 = slot("node1", 6700);

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(
                            Collections.singletonList(s1));

            assertNotNull(result);
            assertEquals(Collections.singletonList(s1), result);
        }

        @Test
        @DisplayName("Slots on one node are sorted by ascending port")
        void testSortSlotsSingleNodeAscendingPorts() {
            WorkerSlot s1 = slot("node1", 6702);
            WorkerSlot s2 = slot("node1", 6700);
            WorkerSlot s3 = slot("node1", 6701);

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(
                            Arrays.asList(s1, s2, s3));

            assertEquals(Arrays.asList(s2, s3, s1), result);
        }

        @Test
        @DisplayName("Slots from multiple nodes are interleaved")
        void testSortSlotsInterleaving() {
            WorkerSlot a1 = slot("nodeA", 6700);
            WorkerSlot a2 = slot("nodeA", 6701);
            WorkerSlot b1 = slot("nodeB", 6700);
            WorkerSlot b2 = slot("nodeB", 6701);

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(
                            Arrays.asList(a2, b2, a1, b1));

            assertNotNull(result);
            assertEquals(4, result.size());
            assertEquals(Arrays.asList(a1, b1, a2, b2), result);
        }

        @Test
        @DisplayName("Nodes with more available slots are prioritized")
        void testSortSlotsPrioritizesLargerGroups() {
            WorkerSlot a1 = slot("nodeA", 6700);
            WorkerSlot b1 = slot("nodeB", 6700);
            WorkerSlot b2 = slot("nodeB", 6701);
            WorkerSlot b3 = slot("nodeB", 6702);

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(
                            Arrays.asList(a1, b3, b1, b2));

            assertNotNull(result);
            assertEquals(4, result.size());

            assertEquals(b1, result.get(0));
            assertEquals(a1, result.get(1));
            assertEquals(b2, result.get(2));
            assertEquals(b3, result.get(3));
        }

        @Test
        @DisplayName("Unequal groups retain every slot")
        void testSortSlotsUnequalGroups() {
            List<WorkerSlot> input = Arrays.asList(
                    slot("nodeA", 6700),
                    slot("nodeA", 6701),
                    slot("nodeA", 6702),
                    slot("nodeB", 6700),
                    slot("nodeC", 6700),
                    slot("nodeC", 6701)
            );

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(input);

            assertNotNull(result);
            assertEquals(input.size(), result.size());
            assertEquals(new HashSet<>(input),
                    new HashSet<>(result));
        }

        @Test
        @DisplayName("Input list is not modified")
        void testSortSlotsDoesNotModifyInput() {
            List<WorkerSlot> input = new ArrayList<>(
                    Arrays.asList(
                            slot("nodeB", 6702),
                            slot("nodeA", 6701),
                            slot("nodeA", 6700)
                    )
            );

            List<WorkerSlot> original =
                    new ArrayList<>(input);

            EvenScheduler.sortSlots(input);

            assertEquals(original, input);
        }

        @Test
        @DisplayName("Equal-sized groups use deterministic node ordering")
        void testSortSlotsEqualSizedGroups() {
            WorkerSlot a = slot("nodeA", 6700);
            WorkerSlot b = slot("nodeB", 6700);
            WorkerSlot c = slot("nodeC", 6700);

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(
                            Arrays.asList(c, b, a));

            assertEquals(Arrays.asList(a, b, c), result);
        }

        @Test
        @DisplayName("Duplicate slots are retained")
        void testSortSlotsDuplicateSlots() {
            WorkerSlot s1 = slot("nodeA", 6700);
            WorkerSlot s2 = slot("nodeA", 6700);

            List<WorkerSlot> result =
                    EvenScheduler.sortSlots(
                            Arrays.asList(s1, s2));

            assertNotNull(result);
            assertEquals(2, result.size());
            assertEquals(s1, result.get(0));
            assertEquals(s2, result.get(1));
        }
    }

    // ============================================================
    // TESTS FOR getAliveAssignedWorkerSlotExecutors()
    // ============================================================

    @Nested
    @DisplayName("getAliveAssignedWorkerSlotExecutors Tests")
    class AliveAssignmentTests {

        @Test
        @DisplayName("Empty assignment produces empty reverse mapping")
        void testEmptyExistingAssignment() {
            mockEmptyAssignment("topology1");

            Map<WorkerSlot, List<ExecutorDetails>> result =
                    EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                            cluster, "topology1");

            assertNotNull(result);
            assertTrue(result.isEmpty());
        }

        @Test
        @DisplayName("Single executor assignment is reversed correctly")
        void testSingleExecutorAssignment() {
            WorkerSlot workerSlot = slot("node1", 6700);
            ExecutorDetails e1 = executor(1, 2);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(e1, workerSlot);

            mockExistingAssignment("topology1", existing);

            Map<WorkerSlot, List<ExecutorDetails>> result =
                    EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                            cluster, "topology1");

            assertEquals(1, result.size());
            assertEquals(Collections.singletonList(e1),
                    result.get(workerSlot));
        }

        @Test
        @DisplayName("Multiple executors sharing a slot are grouped")
        void testMultipleExecutorsSameSlot() {
            WorkerSlot workerSlot = slot("node1", 6700);

            ExecutorDetails e1 = executor(1, 2);
            ExecutorDetails e2 = executor(3, 4);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(e1, workerSlot);
            existing.put(e2, workerSlot);

            mockExistingAssignment("topology1", existing);

            Map<WorkerSlot, List<ExecutorDetails>> result =
                    EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                            cluster, "topology1");

            assertEquals(1, result.size());

            assertEquals(
                    new HashSet<>(Arrays.asList(e1, e2)),
                    new HashSet<>(result.get(workerSlot))
            );
        }

        @Test
        @DisplayName("Executors on different slots remain separated")
        void testExecutorsOnDifferentSlots() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6701);

            ExecutorDetails e1 = executor(1, 2);
            ExecutorDetails e2 = executor(3, 4);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(e1, s1);
            existing.put(e2, s2);

            mockExistingAssignment("topology1", existing);

            Map<WorkerSlot, List<ExecutorDetails>> result =
                    EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                            cluster, "topology1");

            assertEquals(2, result.size());
            assertEquals(Collections.singletonList(e1),
                    result.get(s1));
            assertEquals(Collections.singletonList(e2),
                    result.get(s2));
        }

        @Test
        @DisplayName("Correct topology ID is used to retrieve assignment")
        void testCorrectTopologyIdUsed() {
            mockEmptyAssignment("topology123");

            EvenScheduler.getAliveAssignedWorkerSlotExecutors(
                    cluster, "topology123");

            verify(cluster).getAssignmentById("topology123");
        }
    }

    // ============================================================
    // TESTS FOR scheduleTopologiesEvenly()
    // INDIRECTLY COVERS PRIVATE scheduleTopology()
    // ============================================================

    @Nested
    @DisplayName("scheduleTopologiesEvenly Tests")
    class ScheduleTopologiesTests {

        @Test
        @DisplayName("No topologies requiring scheduling")
        void testNoTopologiesToSchedule() {
            mockScheduling();

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("No available slots produces no assignments")
        void testNoAvailableSlots() {
            ExecutorDetails e1 = executor(1, 1);

            TopologyDetails topology =
                    topology("topology1", 1, e1);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Collections.emptyList());

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("One executor is assigned to one available slot")
        void testSingleExecutorSingleSlot() {
            WorkerSlot workerSlot = slot("node1", 6700);
            ExecutorDetails e1 = executor(1, 1);

            TopologyDetails topology =
                    topology("topology1", 1, e1);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(workerSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster).assign(
                    eq(workerSlot),
                    eq("topology1"),
                    eq(Collections.singletonList(e1)));
        }

        @Test
        @DisplayName("Multiple executors are assigned to one slot")
        void testMultipleExecutorsSingleSlot() {
            WorkerSlot workerSlot = slot("node1", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);

            TopologyDetails topology =
                    topology("topology1", 1, e1, e2, e3);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(workerSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(1, assignments.size());

            assertEquals(
                    new HashSet<>(Arrays.asList(e1, e2, e3)),
                    new HashSet<>(assignments.get(workerSlot))
            );
        }

        @Test
        @DisplayName("Executors are distributed evenly across slots")
        void testRoundRobinDistribution() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);
            ExecutorDetails e4 = executor(4, 4);

            TopologyDetails topology =
                    topology("topology1", 2, e1, e2, e3, e4);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(s1, s2));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(2, assignments.size());

            assertEquals(
                    new HashSet<>(Arrays.asList(e1, e3)),
                    new HashSet<>(assignments.get(s1))
            );

            assertEquals(
                    new HashSet<>(Arrays.asList(e2, e4)),
                    new HashSet<>(assignments.get(s2))
            );
        }

        @Test
        @DisplayName("Executor ordering follows ascending start task")
        void testExecutorsSortedByStartTask() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);

            ExecutorDetails e1 = executor(10, 10);
            ExecutorDetails e2 = executor(1, 1);
            ExecutorDetails e3 = executor(5, 5);

            TopologyDetails topology =
                    topology("topology1", 2, e1, e2, e3);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(s1, s2));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(
                    new HashSet<>(Arrays.asList(e2, e1)),
                    new HashSet<>(assignments.get(s1))
            );

            assertEquals(
                    Collections.singletonList(e3),
                    assignments.get(s2)
            );
        }

        @Test
        @DisplayName("Requested worker count limits slot usage")
        void testWorkerCountLimitsSlots() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);
            WorkerSlot s3 = slot("node3", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);

            TopologyDetails topology =
                    topology("topology1", 1, e1, e2, e3);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(s1, s2, s3));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(1, assignments.size());

            assertEquals(
                    new HashSet<>(Arrays.asList(e1, e2, e3)),
                    allAssignedExecutors(assignments)
            );
        }

        @Test
        @DisplayName("Requesting more workers than slots uses available slots")
        void testMoreWorkersThanAvailableSlots() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);
            ExecutorDetails e4 = executor(4, 4);

            TopologyDetails topology =
                    topology("topology1", 10, e1, e2, e3, e4);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(s1, s2));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(2, assignments.size());

            assertEquals(
                    new HashSet<>(Arrays.asList(e1, e2, e3, e4)),
                    allAssignedExecutors(assignments)
            );
        }

        @Test
        @DisplayName("Existing alive executors are not reassigned")
        void testAliveExecutorsNotReassigned() {
            WorkerSlot existingSlot = slot("node1", 6700);
            WorkerSlot availableSlot = slot("node2", 6700);

            ExecutorDetails alive = executor(1, 1);
            ExecutorDetails newExecutor = executor(2, 2);

            TopologyDetails topology =
                    topology("topology1", 2,
                            alive, newExecutor);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(alive, existingSlot);

            mockScheduling(topology);
            mockExistingAssignment("topology1", existing);

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(availableSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster).assign(
                    eq(availableSlot),
                    eq("topology1"),
                    eq(Collections.singletonList(newExecutor)));

            verify(cluster, never()).assign(
                    eq(existingSlot),
                    eq("topology1"),
                    anyList());
        }

        @Test
        @DisplayName("Only missing executors are scheduled")
        void testOnlyMissingExecutorsScheduled() {
            WorkerSlot existingSlot = slot("node1", 6700);
            WorkerSlot newSlot = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);

            TopologyDetails topology =
                    topology("topology1", 2, e1, e2, e3);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(e1, existingSlot);
            existing.put(e2, existingSlot);

            mockScheduling(topology);
            mockExistingAssignment("topology1", existing);

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(newSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster).assign(
                    eq(newSlot),
                    eq("topology1"),
                    eq(Collections.singletonList(e3)));

            verify(cluster, times(1)).assign(
                    any(WorkerSlot.class),
                    eq("topology1"),
                    anyList());
        }

        @Test
        @DisplayName("No reassignment occurs when all executors are alive")
        void testAllExecutorsAlreadyAlive() {
            WorkerSlot existingSlot = slot("node1", 6700);
            WorkerSlot availableSlot = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);

            TopologyDetails topology =
                    topology("topology1", 2, e1, e2);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(e1, existingSlot);
            existing.put(e2, existingSlot);

            mockScheduling(topology);
            mockExistingAssignment("topology1", existing);

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(availableSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("No reassignment when requested workers are already used")
        void testRequestedWorkersAlreadyAllocated() {
            WorkerSlot existingSlot = slot("node1", 6700);
            WorkerSlot availableSlot = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);

            TopologyDetails topology =
                    topology("topology1", 1, e1, e2);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(e1, existingSlot);

            mockScheduling(topology);
            mockExistingAssignment("topology1", existing);

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(availableSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("No assignment occurs when topology has zero executors")
        void testTopologyWithZeroExecutors() {
            WorkerSlot workerSlot = slot("node1", 6700);

            TopologyDetails topology =
                    topology("topology1", 1);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(workerSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("Zero requested workers produces no assignment")
        void testZeroRequestedWorkers() {
            WorkerSlot workerSlot = slot("node1", 6700);
            ExecutorDetails e1 = executor(1, 1);

            TopologyDetails topology =
                    topology("topology1", 0, e1);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(workerSlot));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("Multiple topologies are scheduled independently")
        void testMultipleTopologies() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);

            TopologyDetails t1 =
                    topology("topology1", 1, e1);

            TopologyDetails t2 =
                    topology("topology2", 1, e2);

            mockScheduling(t1, t2);

            mockEmptyAssignment("topology1");
            mockEmptyAssignment("topology2");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(s1, s2));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster).assign(
                    eq(s1),
                    eq("topology1"),
                    eq(Collections.singletonList(e1)));

            verify(cluster).assign(
                    eq(s1),
                    eq("topology2"),
                    eq(Collections.singletonList(e2)));
        }

        @Test
        @DisplayName("Slots are selected according to sortSlots ordering")
        void testSortedSlotSelection() {
            WorkerSlot a1 = slot("nodeA", 6700);
            WorkerSlot b1 = slot("nodeB", 6700);
            WorkerSlot b2 = slot("nodeB", 6701);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);

            TopologyDetails topology =
                    topology("topology1", 2, e1, e2);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(a1, b2, b1));

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster).assign(
                    eq(b1),
                    eq("topology1"),
                    eq(Collections.singletonList(e1)));

            verify(cluster).assign(
                    eq(a1),
                    eq("topology1"),
                    eq(Collections.singletonList(e2)));

            verify(cluster, never()).assign(
                    eq(b2),
                    eq("topology1"),
                    anyList());
        }

        @Test
        @DisplayName("Existing assignments are preserved when no slots remain")
        void testNoAvailableSlotsWithExistingAssignments() {
            WorkerSlot existingSlot = slot("node1", 6700);

            ExecutorDetails alive = executor(1, 1);
            ExecutorDetails missing = executor(2, 2);

            TopologyDetails topology =
                    topology("topology1", 2, alive, missing);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(alive, existingSlot);

            mockScheduling(topology);
            mockExistingAssignment("topology1", existing);

            when(cluster.getAvailableSlots())
                    .thenReturn(Collections.emptyList());

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());

            assertEquals(existingSlot, existing.get(alive));
        }

        @Test
        @DisplayName("Large executor set is distributed without loss")
        void testLargeExecutorDistribution() {
            List<WorkerSlot> slots = Arrays.asList(
                    slot("node1", 6700),
                    slot("node2", 6700),
                    slot("node3", 6700),
                    slot("node4", 6700)
            );

            ExecutorDetails[] executors =
                    new ExecutorDetails[100];

            for (int i = 0; i < executors.length; i++) {
                executors[i] = executor(i + 1, i + 1);
            }

            TopologyDetails topology =
                    topology("topology1", 4, executors);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(slots);

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(4, assignments.size());

            assertEquals(100,
                    allAssignedExecutors(assignments).size());

            for (List<ExecutorDetails> assigned :
                    assignments.values()) {
                assertEquals(25, assigned.size());
            }

            assertEquals(
                    new HashSet<>(Arrays.asList(executors)),
                    allAssignedExecutors(assignments)
            );
        }

        @Test
        @DisplayName("Uneven executor count is balanced across slots")
        void testUnevenExecutorDistribution() {
            List<WorkerSlot> slots = Arrays.asList(
                    slot("node1", 6700),
                    slot("node2", 6700),
                    slot("node3", 6700)
            );

            ExecutorDetails[] executors = {
                    executor(1, 1),
                    executor(2, 2),
                    executor(3, 3),
                    executor(4, 4),
                    executor(5, 5),
                    executor(6, 6),
                    executor(7, 7)
            };

            TopologyDetails topology =
                    topology("topology1", 3, executors);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(slots);

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(3, assignments.size());

            List<Integer> counts = assignments.values()
                    .stream()
                    .map(List::size)
                    .sorted()
                    .collect(Collectors.toList());

            assertEquals(Arrays.asList(2, 2, 3), counts);

            assertEquals(
                    new HashSet<>(Arrays.asList(executors)),
                    allAssignedExecutors(assignments)
            );
        }

        @Test
        @DisplayName("Executor assignment contains no duplicates")
        void testNoDuplicateExecutorAssignments() {
            List<WorkerSlot> slots = Arrays.asList(
                    slot("node1", 6700),
                    slot("node2", 6700)
            );

            ExecutorDetails[] executors = {
                    executor(1, 1),
                    executor(2, 2),
                    executor(3, 3),
                    executor(4, 4),
                    executor(5, 5)
            };

            TopologyDetails topology =
                    topology("topology1", 2, executors);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(slots);

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            List<ExecutorDetails> assigned =
                    assignments.values()
                            .stream()
                            .flatMap(List::stream)
                            .toList();

            assertEquals(executors.length, assigned.size());

            assertEquals(
                    assigned.size(),
                    new HashSet<>(assigned).size()
            );
        }

        @Test
        @DisplayName("All new assignments use available worker slots")
        void testAssignmentsOnlyUseAvailableSlots() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);
            WorkerSlot s3 = slot("node3", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);

            TopologyDetails topology =
                    topology("topology1", 3, e1, e2, e3);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            List<WorkerSlot> available =
                    Arrays.asList(s1, s2, s3);

            when(cluster.getAvailableSlots())
                    .thenReturn(available);

            EvenScheduler.scheduleTopologiesEvenly(
                    topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertTrue(
                    new HashSet<>(available)
                            .containsAll(assignments.keySet())
            );
        }
    }

    // ============================================================
    // TESTS FOR prepare()
    // ============================================================

    @Nested
    @DisplayName("prepare Tests")
    class PrepareTests {

        @Test
        @DisplayName("prepare accepts an empty configuration")
        void testPrepareWithEmptyConfiguration() {
            assertDoesNotThrow(() ->
                    scheduler.prepare(
                            Collections.emptyMap(),
                            metricsRegistry));
        }

        @Test
        @DisplayName("prepare accepts a populated configuration")
        void testPrepareWithConfiguration() {
            Map<String, Object> conf = new HashMap<>();

            conf.put("test.key", "test.value");
            conf.put("worker.count", 5);
            conf.put("enabled", true);

            assertDoesNotThrow(() ->
                    scheduler.prepare(conf, metricsRegistry));
        }

        @Test
        @DisplayName("prepare accepts null configuration and registry")
        void testPrepareWithNullArguments() {
            assertDoesNotThrow(() ->
                    scheduler.prepare(null, null));
        }

        @Test
        @DisplayName("prepare does not modify configuration")
        void testPrepareDoesNotModifyConfiguration() {
            Map<String, Object> conf = new HashMap<>();

            conf.put("key1", "value1");
            conf.put("key2", 10);

            Map<String, Object> original =
                    new HashMap<>(conf);

            scheduler.prepare(conf, metricsRegistry);

            assertEquals(original, conf);
        }

        @Test
        @DisplayName("prepare performs no registry interactions")
        void testPrepareDoesNotInteractWithRegistry() {
            scheduler.prepare(
                    Collections.emptyMap(),
                    metricsRegistry);

            verifyNoInteractions(metricsRegistry);
        }

        @Test
        @DisplayName("prepare can be invoked repeatedly")
        void testPrepareRepeatedCalls() {
            Map<String, Object> conf = new HashMap<>();

            assertDoesNotThrow(() -> {
                scheduler.prepare(conf, metricsRegistry);
                scheduler.prepare(conf, metricsRegistry);
                scheduler.prepare(conf, metricsRegistry);
            });

            verifyNoInteractions(metricsRegistry);
        }
    }

    // ============================================================
    // TESTS FOR schedule()
    // ============================================================

    @Nested
    @DisplayName("schedule Tests")
    class ScheduleTests {

        @Test
        @DisplayName("schedule delegates to even scheduling logic")
        void testScheduleDelegatesCorrectly() {
            WorkerSlot workerSlot = slot("node1", 6700);
            ExecutorDetails e1 = executor(1, 1);

            TopologyDetails topology =
                    topology("topology1", 1, e1);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(workerSlot));

            scheduler.schedule(topologies, cluster);

            verify(cluster).needsSchedulingTopologies();

            verify(cluster).assign(
                    eq(workerSlot),
                    eq("topology1"),
                    eq(Collections.singletonList(e1)));
        }

        @Test
        @DisplayName("schedule handles no topologies")
        void testScheduleWithNoTopologies() {
            mockScheduling();

            assertDoesNotThrow(() ->
                    scheduler.schedule(topologies, cluster));

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("schedule handles topology without available slots")
        void testScheduleWithoutAvailableSlots() {
            ExecutorDetails e1 = executor(1, 1);

            TopologyDetails topology =
                    topology("topology1", 1, e1);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Collections.emptyList());

            assertDoesNotThrow(() ->
                    scheduler.schedule(topologies, cluster));

            verify(cluster, never()).assign(
                    any(WorkerSlot.class),
                    anyString(),
                    anyList());
        }

        @Test
        @DisplayName("schedule assigns all executors across available slots")
        void testScheduleMultipleExecutors() {
            WorkerSlot s1 = slot("node1", 6700);
            WorkerSlot s2 = slot("node2", 6700);

            ExecutorDetails e1 = executor(1, 1);
            ExecutorDetails e2 = executor(2, 2);
            ExecutorDetails e3 = executor(3, 3);
            ExecutorDetails e4 = executor(4, 4);

            TopologyDetails topology =
                    topology("topology1", 2, e1, e2, e3, e4);

            mockScheduling(topology);
            mockEmptyAssignment("topology1");

            when(cluster.getAvailableSlots())
                    .thenReturn(Arrays.asList(s1, s2));

            scheduler.schedule(topologies, cluster);

            Map<WorkerSlot, List<ExecutorDetails>> assignments =
                    captureAssignments("topology1");

            assertEquals(2, assignments.size());

            assertEquals(
                    new HashSet<>(Arrays.asList(e1, e2, e3, e4)),
                    allAssignedExecutors(assignments)
            );
        }

        @Test
        @DisplayName("schedule does not modify existing assignments")
        void testSchedulePreservesExistingAssignments() {
            WorkerSlot existingSlot = slot("node1", 6700);
            WorkerSlot newSlot = slot("node2", 6700);

            ExecutorDetails alive = executor(1, 1);
            ExecutorDetails missing = executor(2, 2);

            TopologyDetails topology =
                    topology("topology1", 2, alive, missing);

            Map<ExecutorDetails, WorkerSlot> existing =
                    new HashMap<>();

            existing.put(alive, existingSlot);

            Map<ExecutorDetails, WorkerSlot> original =
                    new HashMap<>(existing);

            mockScheduling(topology);
            mockExistingAssignment("topology1", existing);

            when(cluster.getAvailableSlots())
                    .thenReturn(
                            Collections.singletonList(newSlot));

            scheduler.schedule(topologies, cluster);

            assertEquals(original, existing);

            verify(cluster).assign(
                    eq(newSlot),
                    eq("topology1"),
                    eq(Collections.singletonList(missing)));
        }
    }

    // ============================================================
    // TESTS FOR config()
    // ============================================================

    @Nested
    @DisplayName("config Tests")
    class ConfigTests {

        @Test
        @DisplayName("config returns a non-null map")
        void testConfigNotNull() {
            assertNotNull(scheduler.config());
        }

        @Test
        @DisplayName("config returns an empty map")
        void testConfigEmpty() {
            Map<String, Map<String, Double>> config =
                    scheduler.config();

            assertTrue(config.isEmpty());
            assertEquals(0, config.size());
        }

        @Test
        @DisplayName("config returns an immutable map")
        void testConfigImmutable() {
            Map<String, Map<String, Double>> config =
                    scheduler.config();

            Map<String, Double> value = new HashMap<>();

            value.put("metric", 1.0);

            assertThrows(
                    UnsupportedOperationException.class,
                    () -> config.put("test", value)
            );
        }

        @Test
        @DisplayName("config remains empty after prepare")
        void testConfigAfterPrepare() {
            Map<String, Object> conf = new HashMap<>();

            conf.put("test.key", "test.value");

            scheduler.prepare(conf, metricsRegistry);

            assertTrue(scheduler.config().isEmpty());
        }

        @Test
        @DisplayName("Repeated config calls return empty maps")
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
}
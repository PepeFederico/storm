package org.apache.storm.scheduler.evenscheduler;

import org.apache.storm.generated.StormTopology;
import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;

import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

public class EvenSchedulerBBTest {

    private EvenScheduler scheduler;
    private Cluster cluster;

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
        cluster = mock(Cluster.class);
        // Precondizione: Cluster non null e attivo
        when(cluster.getSupervisors()).thenReturn(Collections.emptyMap());
    }

    /*
    *
    *       TESTING METODO public void schedule(Topologies topologies, Cluster cluster)
    *
    * */

    // TC-SCH-01: topologies == null (input non valido)
    @Test
    @DisplayName("TC-SCH-01: topologies null")
    void testScheduleWithNullTopologies() {
        Topologies topologies           = mock(Topologies.class);
        TopologyDetails topology        = createTopologyWithDag("topo-1", 1, 1, true,true);

        when(topologies.getTopologies()).thenReturn(List.of(topology));
        when(topologies.getById("topo-1")).thenReturn(topology);
        when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topology));

        assertDoesNotThrow(() -> scheduler.schedule(null, cluster));
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), anyCollection());
    }

    // TC-SCH-02: topologia strutturalmente valida ma non registrata nel cluster
    @Test
    @DisplayName("TC-SCH-02: topologia valida ma non registrata")
    void testScheduleWithUnregisteredTopology() {
        Topologies topologies = mock(Topologies.class);
        TopologyDetails unregisteredTopo = createTopologyWithDag("topo-1", 1, 1, true,true);

        when(topologies.getTopologies()).thenReturn(List.of(unregisteredTopo));
        when(topologies.getById("topo-unregistered")).thenReturn(null);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, never()).assign(any(WorkerSlot.class), eq("topo-unregistered"), anyCollection());
    }

    // TC-DAG-01: Topologia registrata con solo Spout (nessun Bolt)
    @Test
    @DisplayName("TC-DAG-01: Topologia registrata con solo Spout")
    void testScheduleRegisteredTopologyWithOnlySpout() {
        Topologies topologies = mock(Topologies.class);
        TopologyDetails topo = createTopologyWithDag("topo-only-spout", 1, 1, true, false);
        List<WorkerSlot> availableSlots = createSlots("sup-1", List.of(6700));

        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(topologies.getById("topo-only-spout")).thenReturn(topo);
        when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topo));
        when(cluster.getAvailableSlots()).thenReturn(availableSlots);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, atMost(1)).assign(any(WorkerSlot.class), eq("topo-only-bolt"), anyCollection());
    }

    // TC-DAG-02: Topologia registrata con solo Bolt (nessuno Spout)
    @Test
    @DisplayName("TC-DAG-02: Topologia registrata con solo Bolt")
    void testScheduleRegisteredTopologyWithOnlyBolt() {
        Topologies topologies = mock(Topologies.class);
        TopologyDetails topo = createTopologyWithDag("topo-only-bolt", 1, 1, false, true);
        List<WorkerSlot> availableSlots = createSlots("sup-1", List.of(6700));

        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(topologies.getById("topo-only-bolt")).thenReturn(topo);
        when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topo));
        when(cluster.getAvailableSlots()).thenReturn(availableSlots);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, atMost(1)).assign(any(WorkerSlot.class), eq("topo-only-bolt"), anyCollection());
    }

    // TC-SCH-03: 1 topologia valida (DAG Spout -> Bolt), 0 WorkerSlot disponibili,
    // combinazioni limite su numWorkers in [-1, 2] e numExecutors in [-1, 4]
    @ParameterizedTest(name = "TC-SCH-03 [slots=0, workers={0}, executors={1}]")
    @CsvSource({
            "-1, -1",
            "-1,  4",
            " 2, -1",
            " 2,  4"
    })
    @DisplayName("TC-SCH-03: 0 WorkerSlot disponibili -> nessuna assegnazione completata")
    void testScheduleWithZeroAvailableSlotsParameterized(int numWorkers, int numExecutors) {
        Topologies topologies = mock(Topologies.class);
        TopologyDetails topo = createTopologyWithDag("topo-1", numWorkers, numExecutors, true,true);

        SupervisorDetails sup1 = mock(SupervisorDetails.class);
        when(sup1.getId()).thenReturn("sup-1");

        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(topologies.getById("topo-1")).thenReturn(topo);
        when(cluster.getSupervisors()).thenReturn(Map.of("sup-1", sup1));
        when(cluster.getAssignableSlots(sup1)).thenReturn(Collections.emptyList());

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, never()).assign(any(WorkerSlot.class), eq("topo-1"), anyCollection());
    }

    // TC-SCH-04: 1 topologia valida (DAG Spout -> Bolt), 4 WorkerSlot disponibili
    @ParameterizedTest(name = "TC-SCH-04 [slots=4, workers={0}, executors={1}, maxExpectedAssign={2}]")
    @CsvSource({
            "2, 1, 1", // executor < worker                     -> al più 1 worker assegnabile per mancanza di executor aggiuntivi
            "2, 3, 2", // resto divisione > 1 (3 mod 2 = 1)     -> al più 2 worker richiesti
            "2, 4, 2"  // caso bilanciato (4 / 2 = 2, resto 0)  -> al più 2 worker richiesti
    })
    @DisplayName("TC-SCH-04: 4 WorkerSlot disponibili su sup-1")
    void testScheduleWithAvailableSlotsParameterized(int numWorkers, int numExecutors, int maxExpectedAssign) {
        Topologies topologies = mock(Topologies.class);
        TopologyDetails topo = createTopologyWithDag("topo-1", numWorkers, numExecutors, true,true);

        List<WorkerSlot> availableSlots = createSlots("sup-1", List.of(6700, 6701, 6702, 6703));

        SupervisorDetails sup1 = mock(SupervisorDetails.class);
        when(sup1.getId()).thenReturn("sup-1");
        when(cluster.getSupervisors()).thenReturn(Map.of("sup-1", sup1));
        when(cluster.getAssignableSlots(sup1)).thenReturn(availableSlots);
        when(cluster.getAvailableSlots()).thenReturn(availableSlots);
        when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topo));

        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(topologies.getById("topo-1")).thenReturn(topo);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, atLeastOnce()).assign(any(WorkerSlot.class), eq("topo-1"), anyCollection());
        verify(cluster, atMost(maxExpectedAssign)).assign(any(WorkerSlot.class), eq("topo-1"), anyCollection());
    }

    // TC-SCH-05: 1 topologia valida, numWorkers = 2, numExecutors = 4, 1 WorkerSlot disponibile
    @Test
    @DisplayName("TC-SCH-05: 1 slot disponibile per 2 worker richiesti con 4 executor")
    void testScheduleWithFewerSlotsThanWorkers() {
        Topologies topologies = mock(Topologies.class);
        TopologyDetails topo = createTopologyWithDag("topo-1", 2, 4, true,true);

        List<WorkerSlot> availableSlots = createSlots("sup-1", List.of(6700));

        SupervisorDetails sup1 = mock(SupervisorDetails.class);
        when(sup1.getId()).thenReturn("sup-1");
        when(cluster.getSupervisors()).thenReturn(Map.of("sup-1", sup1));
        when(cluster.getAssignableSlots(sup1)).thenReturn(availableSlots);
        when(cluster.getAvailableSlots()).thenReturn(availableSlots);
        when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topo));

        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(topologies.getById("topo-1")).thenReturn(topo);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, times(1)).assign(any(WorkerSlot.class), eq("topo-1"), anyCollection());
    }

    /*
     *
     *       TESTING METODO public static List<WorkerSlot> sortSlots(List<WorkerSlot> availableSlots)
     *
     * */

    // --- TC-SORT-01: Lista null/empty ---
    @ParameterizedTest(name = "TC-SORT-01: availableSlots=[{0}]")
    @NullAndEmptySource
    @DisplayName("TC-SORT-01: lista slot null/empty")
    void testSortSlotsWithNullInput(List<WorkerSlot> availableSlots) {
        List<WorkerSlot> result = EvenScheduler.sortSlots(availableSlots);

        assertTrue(result == null || result.isEmpty());
    }

    // --- TC-SORT-02: 1 nodo con 1 slot ---
    @Test
    @DisplayName("TC-SORT-02: 1 nodo con 1 slot -> restituisce l'unico slot")
    void testSortSlotsSingleNodeSingleSlot() {
        WorkerSlot slot1 = new WorkerSlot("sup-1", 6700);

        List<WorkerSlot> result = EvenScheduler.sortSlots(List.of(slot1));

        assertEquals(List.of(slot1), result);
    }

    // --- TC-SORT-03: 1 nodo con 2 slot -> ordinamento per porta ---
    @Test
    @DisplayName("TC-SORT-03: 1 nodo con 2 slot -> ordinati per numero di porta")
    void testSortSlotsSingleNodeTwoSlotsOrderedByPort() {
        WorkerSlot port6702 = new WorkerSlot("sup-1", 6702);
        WorkerSlot port6700 = new WorkerSlot("sup-1", 6700);

        // Inseriti in ordine inverso per verificare che avvenga l'ordinamento per porta
        List<WorkerSlot> result = EvenScheduler.sortSlots(List.of(port6702, port6700));

        assertEquals(List.of(port6700, port6702), result);
    }

    // --- TC-SORT-04: 2 nodi (2 slot vs 1 slot) -> ordinamento decrescente per slot disponibili sul nodo ---
    @Test
    @DisplayName("TC-SORT-04: 2 nodi (2 slot vs 1 slot) -> prima il nodo con più slot disponibili")
    void testSortSlotsTwoNodesDescendingBySlotCount() {
        WorkerSlot sup2Slot1 = new WorkerSlot("sup-2", 6700); // nodo con 1 solo slot
        WorkerSlot sup1Port6701 = new WorkerSlot("sup-1", 6701); // nodo con 2 slot
        WorkerSlot sup1Port6700 = new WorkerSlot("sup-1", 6700); // nodo con 2 slot

        // sup-2 (1 slot) messo per primo in input per forzare l'ordinamento
        List<WorkerSlot> result = EvenScheduler.sortSlots(List.of(sup2Slot1, sup1Port6701, sup1Port6700));

        assertEquals(3, result.size());
        // I primi 2 elementi devono appartenere a sup-1 (2 slot disponibili > 1 slot di sup-2), ordinati per porta
        assertEquals(List.of(sup1Port6700, sup2Slot1, sup1Port6701), result);
    }

    /*
     *
     *       TESTING METODO public static Map<WorkerSlot, List<ExecutorDetails>> getAliveAssignedWorkerSlotExecutors(Cluster cluster, String topologyId)
     *
     * */

    // TC-ASG-01: topologyId nulla o vuota
    @ParameterizedTest(name = "TC-ASG-01: topologyId=[{0}]")
    @NullAndEmptySource
    @DisplayName("TC-ASG-01: topologyId null o vuota -> nessuna assegnazione")
    void testGetAssignedWorkerSlotsExecutorsWithNullOrEmptyTopologyId(String topologyId) {
        assertDoesNotThrow(() -> {
            var result = EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, topologyId);
            assertTrue(result.isEmpty());
        });
    }

    // TC-ASG-02: topologyId valida, topologia non registrata su Topologies (e senza assignment sul cluster)
    @Test
    @DisplayName("TC-ASG-02: topologia valida ma non registrata -> mappa vuota")
    void testGetAssignedWorkerSlotsExecutorsUnregisteredTopology() {
        Topologies topologies = mock(Topologies.class);
        String topoId = "topo-unregistered";

        when(topologies.getById(topoId)).thenReturn(null);
        when(topologies.getTopologies()).thenReturn(Collections.emptyList());
        when(cluster.getAssignmentById(topoId)).thenReturn(null);

        var result = EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, topoId);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    // TC-ASG-03: topologia registrata ma senza assegnazioni -> 0 worker
    @Test
    @DisplayName("TC-ASG-03: topologia registrata senza assegnazioni -> 0 worker")
    void testGetAssignedWorkerSlotsExecutorsWithNoAssignments() {
        Topologies topologies = mock(Topologies.class);
        String topoId = "topo-no-assignments";
        TopologyDetails topo = createTopologyWithDag(topoId, 1, 1, true, true);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(Collections.emptyMap());

        when(topologies.getById(topoId)).thenReturn(topo);
        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(cluster.getAssignmentById(topoId)).thenReturn(assignment);

        var result = EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, topoId);

        assertNotNull(result);
        assertEquals(0, result.size());
    }

    // TC-ASG-04: topologia registrata con DAG valido (Spout -> Bolt) e 1 assegnazione -> 1 worker e 1 executor
    @Test
    @DisplayName("TC-ASG-04: DAG valido con 1 assegnazione -> 1 worker e 1 executor")
    void testGetAssignedWorkerSlotsExecutorsWithValidDagAndSingleAssignment() {
        Topologies topologies = mock(Topologies.class);
        String topoId = "topo-valid-dag";
        TopologyDetails topo = createTopologyWithDag(topoId, 1, 1, true, true);

        WorkerSlot slot = new WorkerSlot("sup-1", 6700);
        ExecutorDetails executor = new ExecutorDetails(1, 1);

        Map<ExecutorDetails, WorkerSlot> execToSlot = new LinkedHashMap<>();
        execToSlot.put(executor, slot);

        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(execToSlot);

        when(topologies.getById(topoId)).thenReturn(topo);
        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(cluster.getAssignmentById(topoId)).thenReturn(assignment);

        var result = EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, topoId);

        assertNotNull(result);
        assertEquals(1, result.size());
        assertTrue(result.containsKey(slot));
        assertEquals(1, result.get(slot).size());
        assertTrue(result.get(slot).contains(executor));
    }

    // --- Helper methods ---

    private List<WorkerSlot> createSlots(String nodeId, List<Integer> ports) {
        List<WorkerSlot> slots = new ArrayList<>();
        for (Integer port : ports) {
            slots.add(new WorkerSlot(nodeId, port));
        }
        return slots;
    }

    private TopologyDetails createTopologyWithDag(
            String id,
            int numWorkers,
            int numExecutors,
            boolean hasSpout,
            boolean hasBolt) {

        StormTopology dag = new StormTopology();
        if (hasSpout) {
            dag.set_spouts(new HashMap<>());
        }
        if (hasBolt) {
            dag.set_bolts(new HashMap<>());
        }

        TopologyDetails details = mock(TopologyDetails.class);
        Set<ExecutorDetails> executors = new LinkedHashSet<>();
        for (int i = 0; i < numExecutors; i++) {
            executors.add(new ExecutorDetails(i + 1, i + 1));
        }

        when(details.getId()).thenReturn(id);
        when(details.getTopology()).thenReturn(dag);
        when(details.getNumWorkers()).thenReturn(numWorkers);
        when(details.getExecutors()).thenReturn(executors);
        return details;
    }
}

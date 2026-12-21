package org.apache.storm.scheduler.evenscheduler;

import org.apache.storm.scheduler.*;
import org.apache.storm.scheduler.evenscheduler.utils.HelperMethods;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

public class EvenSchedulerWBTest {

/* @Parametri fondamentali metodo ScheduleTopology()
*
*        List<WorkerSlot> availableSlots = cluster.getAvailableSlots();         --> Prendo Slot correntemente disponibili nel Cluster
*        Set<ExecutorDetails> allExecutors = topology.getExecutors();           --> |Thread| specificata dalla topologia
*        Map<WorkerSlot, List<ExecutorDetails>> aliveAssigned = getAliveAssignedWorkerSlotExecutors(cluster, topology.getId()); --> Prendo posti già occupati (in termini di Slot)
*        int totalSlotsToUse = Math.min(topology.getNumWorkers(), availableSlots.size() + aliveAssigned.size()); --> Minimo[slot richiesti, slot liberi + slot assegnati]
*
*       List<WorkerSlot> sortedList = sortSlots(availableSlots);        --> ordino gli slot correntemente disponibili
*        if (sortedList == null) {
*            LOG.error("No available slots for topology: {}", topology.getName());
*            return new HashMap<ExecutorDetails, WorkerSlot>();
*        }
*       int toIndex = Math.min((totalSlotsToUse - aliveAssigned.size()), sortedList.size());
*       Min[(Slot massimi che posso usare - quelli già assegnati), slot correntemente disponibili]
* */

    private EvenScheduler scheduler;
    private Cluster cluster;
    private HelperMethods helperMethods;
    private Topologies topologies;

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
        helperMethods = new HelperMethods();
        cluster = mock(Cluster.class);
        topologies = mock(Topologies.class);
        // Precondizione: Cluster non null e attivo
        when(cluster.getSupervisors()).thenReturn(Collections.emptyMap());
    }

    // TC-SCH-WB-01: assegnazione già attiva (aliveAssigned non vuoto)
    // - slot=0 (workers 3 o 1): 0 slot liberi -> toIndex=0, reassignSlots vuoto (righe 128-129, 144 false)
    // - slot=1 (workers 3): 1 slot libero su sup-1 -> riassegnazione su 1 slot
    // - slot=4 (workers 3): 4 slot liberi su sup-1 -> riassegnazione su slot disponibili
    @ParameterizedTest(name = "TC-SCH-WB-01 [slots={0}, workers={1}, executors={2}, expectAssign={3}]")
    @CsvSource({
            "6, 4, 8, true",
    })
    @DisplayName("TC-SCH-WB-01: assegnazione pre-esistente con 0, 1 o 4 slot disponibili")
    void testScheduleWithExistingAssignmentParameterized(int slot, int numWorkers, int numExecutors, boolean expectAssign) {
        String topoId = "topo-1";
        TopologyDetails topo = helperMethods.createTopologyWithDag(topoId, numWorkers, numExecutors, true, true);

        WorkerSlot assignedSlot             = new WorkerSlot("sup-1", 6700);
        ExecutorDetails assignedExecutor    = new ExecutorDetails(1, 1);
        ExecutorDetails assignedExecutor1   = new ExecutorDetails(2, 2);
        Map<ExecutorDetails, WorkerSlot> execToSlot = new LinkedHashMap<>();
        execToSlot.put(assignedExecutor, assignedSlot);
        execToSlot.put(assignedExecutor1, assignedSlot);

        List<WorkerSlot> availableSlots;
        availableSlots = helperMethods.createSlots("sup-1", List.of(6702, 6703, 6704, 6705));

        helperMethods.stubRegisteredTopology(topologies, topoId, topo);
        helperMethods.stubAssignment(cluster, topoId, execToSlot);
        helperMethods.stubSchedulingContext(cluster, topo, "sup-1", availableSlots, availableSlots, true);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        if (!expectAssign) {
            verify(cluster, never()).assign(any(WorkerSlot.class), eq(topoId), anyCollection());
        } else {
            verify(cluster, atLeastOnce()).assign(any(WorkerSlot.class), eq(topoId), anyCollection());
        }
    }

    // TC-SCH-WB-01B: assegnazione già attiva (aliveAssigned non vuoto) RIVEDERE!!!!
    // - slot=0 (workers 3 o 1): 0 slot liberi -> toIndex=0, reassignSlots vuoto (righe 128-129, 144 false)
    // - slot=1 (workers 3): 1 slot libero su sup-1 -> riassegnazione su 1 slot
    // - slot=4 (workers 3): 4 slot liberi su sup-1 -> riassegnazione su slot disponibili
    @ParameterizedTest(name = "TC-SCH-WB-01B [slots={0}, workers={1}, executors={2}, expectAssign={3}]")
    @CsvSource({
            "0, 1, 4, false",
    })
    @DisplayName("TC-SCH-WB-01b: assegnazione pre-esistente con 0, 1 o 4 slot disponibili")
    void testScheduleWithExistingAssignmentParameterizedB(int slot, int numWorkers, int numExecutors, boolean expectAssign) {
        String topoId = "topo-1";
        TopologyDetails topo = helperMethods.createTopologyWithDag(topoId, numWorkers, numExecutors, true, true);

        WorkerSlot assignedSlot             = new WorkerSlot("sup-1", 6700);
        ExecutorDetails assignedExecutor    = new ExecutorDetails(1, 1);
        ExecutorDetails assignedExecutor1   = new ExecutorDetails(2, 2);
        Map<ExecutorDetails, WorkerSlot> execToSlot = new LinkedHashMap<>();
        execToSlot.put(assignedExecutor, assignedSlot);
        execToSlot.put(assignedExecutor1, assignedSlot);

        List<WorkerSlot> availableSlots;
        availableSlots = helperMethods.createSlots("sup-1", Collections.emptyList());

        helperMethods.stubRegisteredTopology(topologies, topoId, topo);
        helperMethods.stubAssignment(cluster, topoId, execToSlot);
        helperMethods.stubSchedulingContext(cluster, topo, "sup-1", availableSlots, availableSlots, true);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        if (!expectAssign) {
            verify(cluster, never()).assign(any(WorkerSlot.class), eq(topoId), anyCollection());
        } else {
            verify(cluster, atLeastOnce()).assign(any(WorkerSlot.class), eq(topoId), anyCollection());
        }
    }
}

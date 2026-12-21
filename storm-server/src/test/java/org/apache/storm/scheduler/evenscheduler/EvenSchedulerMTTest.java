package org.apache.storm.scheduler.evenscheduler;

import org.apache.storm.scheduler.*;
import org.apache.storm.scheduler.evenscheduler.utils.HelperMethods;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;

import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

public class EvenSchedulerMTTest {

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

    // TC-SCH-MT-01: Testing prima assegnazione. Verifichiamo l'assegnazione e se la stessa viene eseguita in modod corretto, come da codice (in modo Round Robin)
    @ParameterizedTest(name = "TC-SCH-MT-01 [slots={0}, workers={1}, executors={2}, expectAssign={3}]")
    @CsvSource({
            "10, 5, 10, true",
    })
    @DisplayName("TC-SCH-MT-01: prima assegnazione, con verifica dello scheduling eseguito")
    void testScheduleAssignmentParameterized(int slot, int numWorkers, int numExecutors, boolean expectAssign) {
        String topoId = "topo-1";
        TopologyDetails topo = helperMethods.createTopologyWithDag(topoId, numWorkers, numExecutors, true, true);

        Map<String, List<WorkerSlot>> slotsByNode = buildSlotsBySupervisor();

        List<WorkerSlot> availableSlots = slotsByNode.values().stream()
                .flatMap(List::stream)
                .toList();

        helperMethods.stubRegisteredTopology(topologies, topoId, topo);
        helperMethods.stubAssignment(cluster, topoId, null);
        helperMethods.stubSchedulingContext(cluster, topo, slotsByNode, availableSlots, true);

        //  Setup per il controllo effettivo dello scheduling
        ArgumentCaptor<WorkerSlot> slotCapture = ArgumentCaptor.forClass(WorkerSlot.class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<ExecutorDetails>> execCapture = ArgumentCaptor.forClass(Collection.class);

        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));

        if (!expectAssign) {
            verify(cluster, never()).assign(any(WorkerSlot.class), eq(topoId), anyCollection());
        } else {
            verify(cluster, atLeastOnce()).assign(slotCapture.capture(), eq(topoId), execCapture.capture());

            List<WorkerSlot> assignedSlots = slotCapture.getAllValues();
            List<Collection<ExecutorDetails>> assignedBatches = execCapture.getAllValues();

            // Dominio valido: solo slot effettivamente disponibili
            assertTrue(availableSlots.containsAll(assignedSlots));

            // Cardinalità totale e assenza di duplicati
            Set<ExecutorDetails> seenExecutors = new HashSet<>();
            int totalAssigned = 0;
            for (Collection<ExecutorDetails> batch : assignedBatches) {
                totalAssigned += batch.size();
                seenExecutors.addAll(batch);
            }
            assertEquals(numExecutors, totalAssigned);
            assertEquals(numExecutors, seenExecutors.size());

            // Bilanciamento tra i batch assegnati
            int minBatch = assignedBatches.stream().mapToInt(Collection::size).min().orElse(0);
            int maxBatch = assignedBatches.stream().mapToInt(Collection::size).max().orElse(0);
            assertTrue(maxBatch - minBatch <= 1);
        }
    }

    private Map<String, List<WorkerSlot>> buildSlotsBySupervisor() {
        Map<String, List<WorkerSlot>> slotsByNode = new LinkedHashMap<>();
        slotsByNode.put("sup-3", helperMethods.createSlots("sup-3", List.of(6700, 6701)));
        slotsByNode.put("sup-2", helperMethods.createSlots("sup-2", List.of(6700, 6701, 6702, 6703, 6704)));
        slotsByNode.put("sup-1", helperMethods.createSlots("sup-1", List.of(6700, 6701, 6702)));
        return slotsByNode;
    }
}

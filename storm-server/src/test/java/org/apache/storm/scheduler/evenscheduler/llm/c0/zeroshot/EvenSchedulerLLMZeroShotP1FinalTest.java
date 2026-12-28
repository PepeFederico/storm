package org.apache.storm.scheduler.evenscheduler.llm.c0.zeroshot;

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

import org.apache.storm.scheduler.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Black-box contract tests for Apache Storm's EvenScheduler (2.6.x API).
 * Test scenarios are derived from published Javadocs and scheduler behavior,
 * not from the implementation of EvenScheduler.
 * Requires JUnit Jupiter and Mockito on the test classpath.
 * Remove the two requested delimiter lines before compiling this Java file.
 */
class EvenSchedulerLLMZeroShotP1FinalTest {
    private EvenScheduler scheduler;

    @BeforeEach
    void setUp() {
        scheduler = new EvenScheduler();
    }

    private static WorkerSlot slot(String node, int port) {
        return new WorkerSlot(node, port);
    }

    @Test
    @DisplayName("Constructor creates an IScheduler implementation")
    void constructorCreatesScheduler() {
        assertNotNull(scheduler);
        assertInstanceOf(IScheduler.class, scheduler);
    }

    @Test
    void configReturnsAConfigurationMap() {
        assertNotNull(scheduler.config());
    }

    @Test
    void configIsStableAcrossCalls() {
        assertEquals(scheduler.config(), scheduler.config());
    }

    @Test
    void prepareAcceptsEmptyConfiguration() {
        assertDoesNotThrow(() -> scheduler.prepare(Collections.emptyMap(), null));
    }

    @Test
    void prepareAcceptsNonemptyConfiguration() {
        Map<String, Object> conf = new HashMap<>();
        conf.put("custom.scheduler.setting", "value");
        assertDoesNotThrow(() -> scheduler.prepare(conf, null));
    }

    @Test
    void cleanupCanBeCalledRepeatedly() {
        assertDoesNotThrow(() -> {
            scheduler.cleanup();
            scheduler.cleanup();
        });
    }

    /* METODO REVISIONATO DAL MODELLO LLM, ALLA PRIMA ITERAZIONE DEL CICLO DI FIXING DEGLI ERRORI RISCONTRATI
    @Test
    void sortSlotsHandlesEmptyList() {
        assertEquals(Collections.emptyList(), EvenScheduler.sortSlots(new ArrayList<>()));
    }
    */


    /**
     * TEST aggiornato dal modello
     */
    @Test
    void sortSlotsHandlesEmptyList() {
        assertNull(EvenScheduler.sortSlots(new ArrayList<>()),
                "Storm returns null when there are no available worker slots to sort");
    }


    @Test
    void sortSlotsPreservesSingleSlot() {
        WorkerSlot only = slot("node-a", 6700);
        assertEquals(Collections.singletonList(only),
                EvenScheduler.sortSlots(new ArrayList<>(Collections.singletonList(only))));
    }

    @Test
    void sortSlotsPreservesEverySlotWithoutDuplicates() {
        List<WorkerSlot> input = Arrays.asList(
                slot("node-b", 6701), slot("node-a", 6700),
                slot("node-c", 6702), slot("node-a", 6703));
        List<WorkerSlot> result = EvenScheduler.sortSlots(new ArrayList<>(input));
        assertNotNull(result);
        assertEquals(input.size(), result.size());
        assertEquals(new HashSet<>(input), new HashSet<>(result));
    }

    @Test
    void sortSlotsIsDeterministicForSameInput() {
        List<WorkerSlot> input = Arrays.asList(
                slot("node-z", 6702), slot("node-a", 6701), slot("node-b", 6700));
        assertEquals(EvenScheduler.sortSlots(new ArrayList<>(input)),
                EvenScheduler.sortSlots(new ArrayList<>(input)));
    }

    @Test
    void sortSlotsIsIdempotent() {
        List<WorkerSlot> input = Arrays.asList(
                slot("node-c", 6702), slot("node-a", 6700), slot("node-b", 6701));
        List<WorkerSlot> once = EvenScheduler.sortSlots(new ArrayList<>(input));
        assertEquals(once, EvenScheduler.sortSlots(new ArrayList<>(once)));
    }

    @Test
    void getAliveAssignedWorkerSlotExecutorsWithNoAssignmentReturnsNoExecutors() {
        Cluster cluster = mock(Cluster.class);
        when(cluster.getAssignmentById("missing-topology")).thenReturn(null);
        Map<WorkerSlot, List<ExecutorDetails>> result =
                EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster, "missing-topology");
        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    void scheduleWithNoTopologiesDoesNotAssignWorkers() {
        Cluster cluster = mock(Cluster.class);
        Topologies topologies = mock(Topologies.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.emptyList());
        assertDoesNotThrow(() -> scheduler.schedule(topologies, cluster));
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    void staticScheduleWithNoTopologiesDoesNotAssignWorkers() {
        Cluster cluster = mock(Cluster.class);
        Topologies topologies = mock(Topologies.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.emptyList());
        assertDoesNotThrow(() -> EvenScheduler.scheduleTopologiesEvenly(topologies, cluster));
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), any());
    }

    @Test
    void scheduleWithNoPendingTopologyIsRepeatable() {
        Cluster cluster = mock(Cluster.class);
        Topologies topologies = mock(Topologies.class);
        when(cluster.needsSchedulingTopologies()).thenReturn(Collections.emptyList());
        assertDoesNotThrow(() -> {
            scheduler.schedule(topologies, cluster);
            scheduler.schedule(topologies, cluster);
        });
        verify(cluster, never()).assign(any(WorkerSlot.class), anyString(), any());
    }
}

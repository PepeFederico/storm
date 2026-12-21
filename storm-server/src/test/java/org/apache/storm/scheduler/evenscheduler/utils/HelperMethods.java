package org.apache.storm.scheduler.evenscheduler.utils;

import org.apache.storm.generated.StormTopology;
import org.apache.storm.scheduler.*;

import java.util.*;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class HelperMethods {

    public List<WorkerSlot> createSlots(String nodeId, List<Integer> ports) {
        List<WorkerSlot> slots = new ArrayList<>();
        for (Integer port : ports) {
            slots.add(new WorkerSlot(nodeId, port));
        }
        return slots;
    }

    public TopologyDetails createTopologyWithDag(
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

    public void stubRegisteredTopology(Topologies topologies, String topoId, TopologyDetails topo) {
        when(topologies.getTopologies()).thenReturn(List.of(topo));
        when(topologies.getById(topoId)).thenReturn(topo);
    }

    public void stubUnregisteredTopology(Topologies topologies, String topoId) {
        when(topologies.getTopologies()).thenReturn(Collections.emptyList());
        when(topologies.getById(topoId)).thenReturn(null);
    }

    public void stubSchedulingContext(
            Cluster cluster,
            TopologyDetails topo,
            String supervisorId,
            List<WorkerSlot> assignableSlots,
            List<WorkerSlot> availableSlots,
            boolean needsScheduling
    ) {
        SupervisorDetails sup = mock(SupervisorDetails.class);
        when(sup.getId()).thenReturn(supervisorId);
        when(cluster.getSupervisors()).thenReturn(Map.of(supervisorId, sup));
        when(cluster.getAssignableSlots(sup)).thenReturn(assignableSlots);

        if (availableSlots != null) {
            when(cluster.getAvailableSlots()).thenReturn(availableSlots);
        }
        if (needsScheduling) {
            when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topo));
        }
    }

    public void stubSchedulingContext(
            Cluster cluster,
            TopologyDetails topo,
            Map<String, List<WorkerSlot>> assignableSlotsBySupervisor,
            List<WorkerSlot> availableSlots,
            boolean needsScheduling
    ) {
        Map<String, SupervisorDetails> supervisors = new LinkedHashMap<>();
        for (Map.Entry<String, List<WorkerSlot>> entry : assignableSlotsBySupervisor.entrySet()) {
            String supId = entry.getKey();
            SupervisorDetails sup = mock(SupervisorDetails.class);
            when(sup.getId()).thenReturn(supId);
            supervisors.put(supId, sup);
            when(cluster.getAssignableSlots(sup)).thenReturn(entry.getValue());
        }

        when(cluster.getSupervisors()).thenReturn(supervisors);

        if (availableSlots != null) {
            when(cluster.getAvailableSlots()).thenReturn(availableSlots);
        }
        if (needsScheduling) {
            when(cluster.needsSchedulingTopologies()).thenReturn(List.of(topo));
        }
    }

    public void stubAssignment(Cluster cluster, String topoId, Map<ExecutorDetails, WorkerSlot> executorToSlot) {
        if (executorToSlot == null) {
            when(cluster.getAssignmentById(topoId)).thenReturn(null);
            return;
        }
        SchedulerAssignment assignment = mock(SchedulerAssignment.class);
        when(assignment.getExecutorToSlot()).thenReturn(executorToSlot);
        when(cluster.getAssignmentById(topoId)).thenReturn(assignment);
    }
}


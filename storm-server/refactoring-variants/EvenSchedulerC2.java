package org.apache.storm.scheduler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.apache.storm.metric.StormMetricsRegistry;
import org.apache.storm.shade.com.google.common.annotations.VisibleForTesting;
import org.apache.storm.shade.com.google.common.collect.Sets;
import org.apache.storm.utils.ServerUtils;
import org.apache.storm.utils.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class EvenScheduler implements IScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(EvenScheduler.class);

    @VisibleForTesting
    public static List<WorkerSlot> sortSlots(List<WorkerSlot> availableSlots) {

        if (availableSlots == null || availableSlots.isEmpty()) {
            return null;
        }

        // Raggruppamento degli slot per nodo.
        Map<String, List<WorkerSlot>> slotGroups = new TreeMap<>();

        for (WorkerSlot slot : availableSlots) {
            String node = slot.getNodeId();
            slotGroups.computeIfAbsent(node, key -> new ArrayList<>()).add(slot);
        }

        // Ordinamento crescente per numero di porta.
        for (List<WorkerSlot> slots : slotGroups.values()) {
            slots.sort((slot1, slot2) -> Integer.compare(slot1.getPort(), slot2.getPort()));
        }

        // Ordinamento decrescente per numero di slot disponibili.
        List<List<WorkerSlot>> groupedSlots = new ArrayList<>(slotGroups.values());

        groupedSlots.sort((group1, group2) -> Integer.compare(group2.size(), group1.size()));

        // Distribuzione interleaved degli slot.
        return ServerUtils.interleaveAll(groupedSlots);
    }

    public static Map<WorkerSlot, List<ExecutorDetails>> getAliveAssignedWorkerSlotExecutors(Cluster cluster, String topologyId) {
        if (cluster == null || topologyId == null || topologyId.isEmpty()) {
            return Collections.emptyMap();
        }
        SchedulerAssignment existingAssignment = cluster.getAssignmentById(topologyId);
        if (existingAssignment == null) {
            return Collections.emptyMap();
        }

        Map<ExecutorDetails, WorkerSlot> executorToSlot = existingAssignment.getExecutorToSlot();
        if (executorToSlot == null || executorToSlot.isEmpty()) {
            return Collections.emptyMap();
        }

        return Utils.reverseMap(executorToSlot);
    }

    private static Map<ExecutorDetails, WorkerSlot> scheduleTopology(TopologyDetails topology, Cluster cluster) {
        Map<ExecutorDetails, WorkerSlot> reassignment = new HashMap<>();

        if (topology == null || cluster == null) {
            return reassignment;
        }

        List<WorkerSlot> availableSlots = cluster.getAvailableSlots();

        if (availableSlots == null || availableSlots.isEmpty()) {
            LOG.error("No available slots for topology: {}", topology.getName());
            return reassignment;
        }

        Set<ExecutorDetails> allExecutors = topology.getExecutors();
        if (allExecutors == null || allExecutors.isEmpty()) {
            return reassignment;
        }

        Map<WorkerSlot, List<ExecutorDetails>> aliveAssigned = getAliveAssignedWorkerSlotExecutors(cluster, topology.getId());
        int requestedWorkers = topology.getNumWorkers();

        if (requestedWorkers <= 0) {
            return reassignment;
        }

        int totalSlotsToUse = Math.min(requestedWorkers, availableSlots.size() + aliveAssigned.size());
        List<WorkerSlot> sortedSlots = sortSlots(availableSlots);
        if (sortedSlots == null || sortedSlots.isEmpty()) {
            return reassignment;
        }

        int slotsToAssign = totalSlotsToUse - aliveAssigned.size();
        if (slotsToAssign <= 0) {
            return reassignment;
        }

        slotsToAssign = Math.min(slotsToAssign, sortedSlots.size());
        List<WorkerSlot> reassignSlots = sortedSlots.subList(0, slotsToAssign);

        // Individuazione degli executor già assegnati.
        Set<ExecutorDetails> aliveExecutors = new HashSet<>();

        for (List<ExecutorDetails> executors : aliveAssigned.values()) {
            if (executors != null) {
                aliveExecutors.addAll(executors);
            }
        }

        // Individuazione degli executor da riassegnare.
        Set<ExecutorDetails> reassignExecutors = Sets.difference(allExecutors, aliveExecutors);
        if (reassignExecutors.isEmpty()) {
            return reassignment;
        }

        List<ExecutorDetails> executors = new ArrayList<>(reassignExecutors);
        // Ordinamento crescente per startTask.
        executors.sort((executor1, executor2) -> Integer.compare(executor1.getStartTask(), executor2.getStartTask()));
        // Distribuzione round-robin degli executor.
        for (int i = 0; i < executors.size(); i++) {
            WorkerSlot slot = reassignSlots.get(i % reassignSlots.size());
            reassignment.put(executors.get(i), slot);
        }

        if (!reassignment.isEmpty()) {
            LOG.info("Available slots: {}", availableSlots);
        }

        return reassignment;
    }

    public static void scheduleTopologiesEvenly(Topologies topologies, Cluster cluster) {
        if (topologies == null || cluster == null) {
            return;
        }

        for (TopologyDetails topology : cluster.needsSchedulingTopologies()) {
            if (topology == null) {
                continue;
            }

            String topologyId = topology.getId();
            // Verifica che la topologia sia registrata.
            if (topologies.getById(topologyId) == null) {
                continue;
            }

            Map<ExecutorDetails, WorkerSlot> newAssignment = scheduleTopology(topology, cluster);
            if (newAssignment.isEmpty()) {
                continue;
            }

            Map<WorkerSlot, List<ExecutorDetails>> nodePortToExecutors = Utils.reverseMap(newAssignment);

            for (Map.Entry<WorkerSlot, List<ExecutorDetails>> entry : nodePortToExecutors.entrySet()) {
                WorkerSlot nodePort = entry.getKey();
                List<ExecutorDetails> executors = entry.getValue();
                if (executors != null && !executors.isEmpty()) {
                    cluster.assign(nodePort, topologyId, executors);
                }
            }
        }
    }

    @Override
    public void prepare(Map<String, Object> conf, StormMetricsRegistry metricsRegistry) {
        // No operation required.
    }

    @Override
    public void schedule(Topologies topologies, Cluster cluster) {
        scheduleTopologiesEvenly(topologies, cluster);
    }

    @Override
    public Map<String, Map<String, Double>> config() {
        return Collections.emptyMap();
    }
}
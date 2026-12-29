package org.apache.storm.scheduler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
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

        // Ordinamento degli slot per porta crescente.
        for (List<WorkerSlot> slots : slotGroups.values()) {
            slots.sort(Comparator.comparingInt(WorkerSlot::getPort));
        }

        // Ordinamento dei gruppi per numero di slot decrescente.
        List<List<WorkerSlot>> list = new ArrayList<>(slotGroups.values());
        list.sort((o1, o2) -> Integer.compare(o2.size(), o1.size()));

        // Distribuzione interleaved degli slot.
        return ServerUtils.interleaveAll(list);
    }

    public static Map<WorkerSlot, List<ExecutorDetails>> getAliveAssignedWorkerSlotExecutors(Cluster cluster, String topologyId) {
        SchedulerAssignment existingAssignment = cluster.getAssignmentById(topologyId);
        Map<ExecutorDetails, WorkerSlot> executorToSlot = null;

        if (existingAssignment != null) {
            executorToSlot = existingAssignment.getExecutorToSlot();
        }

        return Utils.reverseMap(executorToSlot);
    }

    private static Map<ExecutorDetails, WorkerSlot> scheduleTopology(TopologyDetails topology, Cluster cluster) {
        List<WorkerSlot> availableSlots = cluster.getAvailableSlots();
        Set<ExecutorDetails> allExecutors = topology.getExecutors();
        Map<WorkerSlot, List<ExecutorDetails>> aliveAssigned = getAliveAssignedWorkerSlotExecutors(cluster, topology.getId());
        int totalSlotsToUse = Math.min(topology.getNumWorkers(), availableSlots.size() + aliveAssigned.size());

        List<WorkerSlot> sortedList = sortSlots(availableSlots);
        if (sortedList == null) {
            LOG.error("No available slots for topology: {}", topology.getName());
            return new HashMap<>();
        }

        // Evita indici negativi in caso di numWorkers < 0.
        int slotsToAssign = Math.max(0, totalSlotsToUse - aliveAssigned.size());
        int toIndex = Math.min(slotsToAssign, sortedList.size());

        List<WorkerSlot> reassignSlots = sortedList.subList(0, toIndex);
        Set<ExecutorDetails> aliveExecutors = new HashSet<>();

        for (List<ExecutorDetails> executors : aliveAssigned.values()) {
            aliveExecutors.addAll(executors);
        }

        Set<ExecutorDetails> reassignExecutors = Sets.difference(allExecutors, aliveExecutors);
        Map<ExecutorDetails, WorkerSlot> reassignment = new HashMap<>();
        if (reassignSlots.isEmpty()) {
            return reassignment;
        }

        List<ExecutorDetails> executors = new ArrayList<>(reassignExecutors);
        // Ordinamento degli executor per startTask crescente.
        executors.sort(Comparator.comparingInt(ExecutorDetails::getStartTask));

        // Distribuzione round-robin degli executor.
        for (int i = 0; i < executors.size(); i++) {
            reassignment.put(executors.get(i), reassignSlots.get(i % reassignSlots.size()));
        }

        if (!reassignment.isEmpty()) {
            LOG.info("Available slots: {}", availableSlots);
        }

        return reassignment;
    }

    public static void scheduleTopologiesEvenly(Topologies topologies, Cluster cluster) {
        for (TopologyDetails topology : cluster.needsSchedulingTopologies()) {
            String topologyId = topology.getId();
            Map<ExecutorDetails, WorkerSlot> newAssignment = scheduleTopology(topology, cluster);
            Map<WorkerSlot, List<ExecutorDetails>> nodePortToExecutors = Utils.reverseMap(newAssignment);
            for (Map.Entry<WorkerSlot, List<ExecutorDetails>> entry : nodePortToExecutors.entrySet()) {
                WorkerSlot nodePort = entry.getKey();
                List<ExecutorDetails> executors = entry.getValue();
                cluster.assign(nodePort, topologyId, executors);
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
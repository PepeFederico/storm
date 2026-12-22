package org.apache.storm.scheduler.evenscheduler.randoop.c0;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class RegressionTest0 {

    public static boolean debug = false;

    public void assertBooleanArrayEquals(boolean[] expectedArray, boolean[] actualArray) {
        if (expectedArray.length != actualArray.length) {
            throw new AssertionError("Array lengths differ: " + expectedArray.length + " != " + actualArray.length);
        }
        for (int i = 0; i < expectedArray.length; i++) {
            if (expectedArray[i] != actualArray[i]) {
                throw new AssertionError("Arrays differ at index " + i + ": " + expectedArray[i] + " != " + actualArray[i]);
            }
        }
    }

    @Test
    public void test0001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0001");
        org.apache.storm.scheduler.Topologies topologies0 = null;
        org.apache.storm.scheduler.Cluster cluster1 = null;
        // The following exception was thrown during execution in test generation
        try {
            org.apache.storm.scheduler.EvenScheduler.scheduleTopologiesEvenly(topologies0, cluster1);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0002");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.lang.Class<?> wildcardClass4 = workerSlotList1.getClass();
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0003");
        java.lang.Object obj0 = new java.lang.Object();
        java.lang.Class<?> wildcardClass1 = obj0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass1);
    }

    @Test
    public void test0004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0004");
        org.apache.storm.scheduler.Cluster cluster0 = null;
        // The following exception was thrown during execution in test generation
        try {
            java.util.Map<org.apache.storm.scheduler.WorkerSlot, java.util.List<org.apache.storm.scheduler.ExecutorDetails>> workerSlotMap2 = org.apache.storm.scheduler.EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster0, "");
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.getAssignmentById(String)\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0005");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        org.apache.storm.scheduler.Topologies topologies1 = null;
        org.apache.storm.scheduler.Cluster cluster2 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies1, cluster2);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0006");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies4 = null;
        org.apache.storm.scheduler.Cluster cluster5 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies4, cluster5);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0007");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0008");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass2 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass2);
    }

    @Test
    public void test0009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0009");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0010");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0011");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList3);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
    }

    @Test
    public void test0012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0012");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList4);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
    }

    @Test
    public void test0013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0013");
        org.apache.storm.scheduler.Cluster cluster0 = null;
        // The following exception was thrown during execution in test generation
        try {
            java.util.Map<org.apache.storm.scheduler.WorkerSlot, java.util.List<org.apache.storm.scheduler.ExecutorDetails>> workerSlotMap2 = org.apache.storm.scheduler.EvenScheduler.getAliveAssignedWorkerSlotExecutors(cluster0, "hi!");
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.getAssignmentById(String)\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0014");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("" +
                    "Expected exception of type java.lang.NullPointerException; " +
                    "message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0015");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0016");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0017");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0018");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0019");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0020");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0021");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass2 = strMap1.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass2);
    }

    @Test
    public void test0022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0022");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass3 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass3);
    }

    @Test
    public void test0023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0023");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList5);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
    }

    @Test
    public void test0024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0024");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0025");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass4 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test0026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0026");
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList0 = null;
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList0);
        org.junit.Assert.assertNull(workerSlotList1);
    }

    @Test
    public void test0027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0027");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass5 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0028");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0029");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0030");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0031");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0032");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = strMap5.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0033");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0034");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0035");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies4 = null;
        org.apache.storm.scheduler.Cluster cluster5 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies4, cluster5);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0036");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0037");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0038");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0039");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass5 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0040");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0041");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0042");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0043");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.lang.Class<?> wildcardClass7 = workerSlotList1.getClass();
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0044");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0045");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0046");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = strMap12.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0047");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0048");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0049");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        // The following exception was thrown during execution in test generation
        try {
            java.lang.Class<?> wildcardClass4 = workerSlotList3.getClass();
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"Object.getClass()\" because \"o\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
    }

    @Test
    public void test0050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0050");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        org.apache.storm.scheduler.Topologies topologies4 = null;
        org.apache.storm.scheduler.Cluster cluster5 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies4, cluster5);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0051");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        org.apache.storm.scheduler.Topologies topologies5 = null;
        org.apache.storm.scheduler.Cluster cluster6 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies5, cluster6);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0052");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0053");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0054");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = strMap7.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0055");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0056");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = strMap12.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0057");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0058");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test0059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0059");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0060");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0061");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0062");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0063");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0064");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0065");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0066");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0067");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0068");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0069");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0070");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0071");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0072");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0073");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0074");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0075");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0076");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0077");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0078");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = strMap5.getClass();
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0079");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0080");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies5 = null;
        org.apache.storm.scheduler.Cluster cluster6 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies5, cluster6);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test0081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0081");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0082");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0083");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0084");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0085");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test0086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0086");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0087");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0088");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList6);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
    }

    @Test
    public void test0089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0089");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0090");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0091");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0092");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test0093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0093");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0094");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0095");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0096");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test0097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0097");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0098");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0099");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test0100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0100");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0101");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0102");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0103");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = strMap10.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0104");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList8);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
    }

    @Test
    public void test0105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0105");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0106");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0107");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0108");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0109");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0110");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0111");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0112");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList7);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
    }

    @Test
    public void test0113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0113");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0114");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0115");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0116");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0117");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0118");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0119");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0120");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.lang.Class<?> wildcardClass8 = workerSlotList1.getClass();
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0121");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0122");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0123");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0124");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0125");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies5 = null;
        org.apache.storm.scheduler.Cluster cluster6 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies5, cluster6);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test0126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0126");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0127");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0128");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0129");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0130");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0131");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0132");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0133");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0134");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0135");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0136");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0137");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0138");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0139");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0140");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0141");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0142");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0143");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass19 = strMap18.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0144");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0145");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test0146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0146");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0147");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0148");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0149");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test0150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0150");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0151");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0152");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0153");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0154");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0155");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0156");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0157");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0158");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0159");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies2 = null;
        org.apache.storm.scheduler.Cluster cluster3 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies2, cluster3);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0160");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0161");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0162");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0163");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0164");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0165");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test0166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0166");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0167");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test0168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0168");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0169");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test0170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0170");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0171");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0172");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0173");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0174");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies4 = null;
        org.apache.storm.scheduler.Cluster cluster5 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies4, cluster5);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test0175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0175");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0176");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0177");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0178");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0179");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0180");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0181");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies5 = null;
        org.apache.storm.scheduler.Cluster cluster6 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies5, cluster6);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0182");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0183");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0184");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0185");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0186");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0187");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0188");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0189");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0190");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0191");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0192");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass5 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0193");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0194");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0195");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0196");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0197");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0198");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0199");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0200");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0201");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0202");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0203");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0204");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList9);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
    }

    @Test
    public void test0205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0205");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0206");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0207");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0208");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0209");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0210");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList11 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList12 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList11);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
        org.junit.Assert.assertNull(workerSlotList11);
        org.junit.Assert.assertNull(workerSlotList12);
    }

    @Test
    public void test0211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0211");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0212");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass7 = strMap6.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0213");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0214");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0215");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList11 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList12 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList13 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList12);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
        org.junit.Assert.assertNull(workerSlotList11);
        org.junit.Assert.assertNull(workerSlotList12);
        org.junit.Assert.assertNull(workerSlotList13);
    }

    @Test
    public void test0216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0216");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0217");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0218");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0219");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = strMap7.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0220");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0221");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0222");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0223");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test0224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0224");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0225");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0226");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0227");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test0228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0228");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0229");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0230");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0231");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0232");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0233");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0234");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0235");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0236");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0237");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0238");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0239");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test0240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0240");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0241");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0242");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0243");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0244");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0245");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test0246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0246");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0247");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0248");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0249");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0250");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0251");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0252");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0253");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies25 = null;
        org.apache.storm.scheduler.Cluster cluster26 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies25, cluster26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test0254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0254");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0255");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test0256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0256");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0257");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test0258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0258");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0259");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test0260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0260");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test0261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0261");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0262");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0263");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test0264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0264");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0265");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test0266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0266");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies8 = null;
        org.apache.storm.scheduler.Cluster cluster9 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies8, cluster9);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0267");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0268");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0269");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0270");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0271");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0272");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0273");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.lang.Class<?> wildcardClass10 = workerSlotList1.getClass();
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0274");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test0275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0275");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0276");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test0277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0277");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0278");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.lang.Class<?> wildcardClass11 = workerSlotList1.getClass();
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0279");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0280");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0281");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList11 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList10);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
        org.junit.Assert.assertNull(workerSlotList11);
    }

    @Test
    public void test0282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0282");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0283");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0284");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0285");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0286");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies25 = null;
        org.apache.storm.scheduler.Cluster cluster26 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies25, cluster26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test0287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0287");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0288");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = strMap8.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0289");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0290");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0291");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0292");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0293");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0294");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0295");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test0296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0296");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies5 = null;
        org.apache.storm.scheduler.Cluster cluster6 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies5, cluster6);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0297");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0298");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0299");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0300");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0301");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0302");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0303");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.apache.storm.scheduler.Topologies topologies25 = null;
        org.apache.storm.scheduler.Cluster cluster26 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies25, cluster26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0304");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0305");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = strMap7.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0306");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0307");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test0308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0308");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0309");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
    }

    @Test
    public void test0310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0310");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0311");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0312");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test0313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0313");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0314");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0315");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test0316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0316");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0317() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0317");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test0318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0318");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0319");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0320");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0321");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0322");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0323");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0324");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0325");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0326");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0327");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test0328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0328");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0329");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test0330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0330");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test0331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0331");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList11 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList12 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList13 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList14 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList14);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
        org.junit.Assert.assertNull(workerSlotList11);
        org.junit.Assert.assertNull(workerSlotList12);
        org.junit.Assert.assertNull(workerSlotList13);
        org.junit.Assert.assertNull(workerSlotList14);
        org.junit.Assert.assertNull(workerSlotList15);
    }

    @Test
    public void test0332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0332");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0333");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0334");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0335");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0336");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0337");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0338");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0339");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0340");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0341");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = strMap12.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0342");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0343");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0344");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0345");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test0346() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0346");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0347");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0348() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0348");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0349() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0349");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        java.lang.Class<?> wildcardClass29 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass29);
    }

    @Test
    public void test0350() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0350");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0351() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0351");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0352() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0352");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0353() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0353");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0354() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0354");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0355() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0355");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        // The following exception was thrown during execution in test generation
        try {
            java.lang.Class<?> wildcardClass5 = workerSlotList4.getClass();
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"Object.getClass()\" because \"o\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
    }

    @Test
    public void test0356() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0356");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0357() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0357");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0358() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0358");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0359() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0359");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0360() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0360");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList5 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList6 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList7 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList8 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList9 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList10 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList11 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList12 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList13 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList14 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList13);
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNull(workerSlotList5);
        org.junit.Assert.assertNull(workerSlotList6);
        org.junit.Assert.assertNull(workerSlotList7);
        org.junit.Assert.assertNull(workerSlotList8);
        org.junit.Assert.assertNull(workerSlotList9);
        org.junit.Assert.assertNull(workerSlotList10);
        org.junit.Assert.assertNull(workerSlotList11);
        org.junit.Assert.assertNull(workerSlotList12);
        org.junit.Assert.assertNull(workerSlotList13);
        org.junit.Assert.assertNull(workerSlotList14);
    }

    @Test
    public void test0361() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0361");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0362() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0362");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0363() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0363");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0364() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0364");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test0365() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0365");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test0366() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0366");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test0367() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0367");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0368() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0368");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0369() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0369");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0370() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0370");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0371() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0371");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0372() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0372");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0373() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0373");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0374() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0374");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0375() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0375");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0376() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0376");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0377() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0377");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test0378() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0378");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test0379() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0379");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0380() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0380");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0381() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0381");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0382() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0382");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies24 = null;
        org.apache.storm.scheduler.Cluster cluster25 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies24, cluster25);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0383() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0383");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test0384() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0384");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0385() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0385");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0386() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0386");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0387() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0387");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0388() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0388");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0389() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0389");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0390() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0390");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0391() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0391");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0392() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0392");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0393() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0393");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0394() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0394");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0395() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0395");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test0396() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0396");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test0397() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0397");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0398() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0398");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0399() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0399");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0400() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0400");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0401() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0401");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0402() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0402");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0403() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0403");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0404() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0404");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = strMap5.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test0405() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0405");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0406() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0406");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test0407() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0407");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test0408() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0408");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0409() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0409");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0410() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0410");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0411() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0411");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0412() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0412");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0413() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0413");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0414() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0414");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0415() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0415");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test0416() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0416");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0417() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0417");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test0418() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0418");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test0419() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0419");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0420() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0420");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0421() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0421");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test0422() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0422");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0423() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0423");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0424() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0424");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test0425() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0425");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies7 = null;
        org.apache.storm.scheduler.Cluster cluster8 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies7, cluster8);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0426() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0426");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies28 = null;
        org.apache.storm.scheduler.Cluster cluster29 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies28, cluster29);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0427() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0427");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test0428() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0428");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0429() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0429");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0430() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0430");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0431() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0431");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test0432() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0432");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0433() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0433");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0434() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0434");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0435() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0435");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0436() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0436");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test0437() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0437");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0438() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0438");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0439() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0439");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0440() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0440");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0441() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0441");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0442() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0442");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test0443() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0443");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0444() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0444");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test0445() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0445");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies24 = null;
        org.apache.storm.scheduler.Cluster cluster25 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies24, cluster25);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0446() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0446");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test0447() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0447");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0448() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0448");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test0449() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0449");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = strMap12.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test0450() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0450");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0451() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0451");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test0452() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0452");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass5 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0453() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0453");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.lang.Class<?> wildcardClass5 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test0454() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0454");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test0455() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0455");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test0456() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0456");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test0457() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0457");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0458() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0458");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test0459() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0459");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0460() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0460");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0461() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0461");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies4 = null;
        org.apache.storm.scheduler.Cluster cluster5 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies4, cluster5);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap2);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test0462() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0462");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test0463() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0463");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.apache.storm.scheduler.Topologies topologies29 = null;
        org.apache.storm.scheduler.Cluster cluster30 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies29, cluster30);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test0464() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0464");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies12 = null;
        org.apache.storm.scheduler.Cluster cluster13 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies12, cluster13);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0465() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0465");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0466() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0466");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0467() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0467");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies10 = null;
        org.apache.storm.scheduler.Cluster cluster11 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies10, cluster11);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test0468() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0468");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0469() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0469");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test0470() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0470");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies19 = null;
        org.apache.storm.scheduler.Cluster cluster20 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies19, cluster20);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0471() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0471");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test0472() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0472");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0473() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0473");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0474() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0474");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0475() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0475");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0476() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0476");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test0477() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0477");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass27 = strMap26.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test0478() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0478");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0479() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0479");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0480() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0480");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = strMap8.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test0481() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0481");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies16 = null;
        org.apache.storm.scheduler.Cluster cluster17 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies16, cluster17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0482() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0482");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies11 = null;
        org.apache.storm.scheduler.Cluster cluster12 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies11, cluster12);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0483() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0483");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test0484() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0484");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test0485() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0485");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies17 = null;
        org.apache.storm.scheduler.Cluster cluster18 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies17, cluster18);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test0486() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0486");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0487() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0487");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0488() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0488");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test0489() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0489");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies25 = null;
        org.apache.storm.scheduler.Cluster cluster26 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies25, cluster26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test0490() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0490");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test0491() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0491");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass32 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass32);
    }

    @Test
    public void test0492() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0492");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies9 = null;
        org.apache.storm.scheduler.Cluster cluster10 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies9, cluster10);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test0493() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0493");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test0494() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0494");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test0495() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0495");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies13 = null;
        org.apache.storm.scheduler.Cluster cluster14 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies13, cluster14);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test0496() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0496");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0497() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0497");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test0498() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0498");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test0499() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0499");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies6 = null;
        org.apache.storm.scheduler.Cluster cluster7 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies6, cluster7);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test0500() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest0.test0500");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies2 = null;
        org.apache.storm.scheduler.Cluster cluster3 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies2, cluster3);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }
}


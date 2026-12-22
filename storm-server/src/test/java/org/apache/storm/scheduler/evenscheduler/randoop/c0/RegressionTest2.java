package org.apache.storm.scheduler.evenscheduler.randoop.c0;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class RegressionTest2 {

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
    public void test1001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1001");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1002");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test1003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1003");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1004");
        org.apache.storm.scheduler.WorkerSlot[] workerSlotArray0 = new org.apache.storm.scheduler.WorkerSlot[] {};
        java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot> workerSlotList1 = new java.util.ArrayList<org.apache.storm.scheduler.WorkerSlot>();
        boolean boolean2 = java.util.Collections.addAll((java.util.Collection<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1, workerSlotArray0);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList3 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList4 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.lang.Class<?> wildcardClass5 = workerSlotList1.getClass();
        org.junit.Assert.assertNotNull(workerSlotArray0);
        org.junit.Assert.assertArrayEquals(workerSlotArray0, new org.apache.storm.scheduler.WorkerSlot[] {});
        org.junit.Assert.assertTrue("'" + boolean2 + "' != '" + false + "'", boolean2 == false);
        org.junit.Assert.assertNull(workerSlotList3);
        org.junit.Assert.assertNull(workerSlotList4);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test1005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1005");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1006");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test1007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1007");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1008");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1009");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1010");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1011");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1012");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1013");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1014");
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
        evenScheduler0.cleanup();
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
    public void test1015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1015");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1016");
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1017");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1018");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1019");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1020");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test1021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1021");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1022");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1023");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1024");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap30 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap30);
    }

    @Test
    public void test1025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1025");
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
    public void test1026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1026");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1027");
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
    public void test1028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1028");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1029");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList16 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList17 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList18 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList19 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList20 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList21 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList22 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList21);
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
        org.junit.Assert.assertNull(workerSlotList16);
        org.junit.Assert.assertNull(workerSlotList17);
        org.junit.Assert.assertNull(workerSlotList18);
        org.junit.Assert.assertNull(workerSlotList19);
        org.junit.Assert.assertNull(workerSlotList20);
        org.junit.Assert.assertNull(workerSlotList21);
        org.junit.Assert.assertNull(workerSlotList22);
    }

    @Test
    public void test1030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1030");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1031");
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
    }

    @Test
    public void test1032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1032");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1033");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap25);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1034");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1035");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1036");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1037");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1038");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1039");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1040");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1041");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1042");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1043");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = strMap20.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1044");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass4 = strMap3.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass4);
    }

    @Test
    public void test1045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1045");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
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
    public void test1046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1046");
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
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test1047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1047");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1048");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1049");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1050");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    }

    @Test
    public void test1051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1051");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1052");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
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
    public void test1053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1053");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1054");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1055");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1056");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1057");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1058");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test1059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1059");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1060");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    }

    @Test
    public void test1061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1061");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1062");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1063");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
    public void test1064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1064");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1065");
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
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1066");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1067");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1068");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1069");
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
        java.lang.Class<?> wildcardClass12 = workerSlotList1.getClass();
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
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1070");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1071");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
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
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1072");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = strMap7.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1073");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1074");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap25);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test1075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1075");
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
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1076");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1077");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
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
    public void test1078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1078");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1079");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1080");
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
    }

    @Test
    public void test1081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1081");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1082");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1083");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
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
    public void test1084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1084");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1085");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1086");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1087");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1088");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1089");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test1090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1090");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1091");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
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
    public void test1092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1092");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1093");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1094");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1095");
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
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1096");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1097");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1098");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1099");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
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
    }

    @Test
    public void test1100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1100");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1101");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test1102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1102");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1103");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1104");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1105");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1106");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1107");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test1108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1108");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1109");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1110");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1111");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1112");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1113");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass33 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(wildcardClass33);
    }

    @Test
    public void test1114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1114");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap2);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1115");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = strMap5.getClass();
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test1116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1116");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1117");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1118");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1119");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList16 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList17 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList18 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList19 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList20 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList21 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList22 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList23 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList22);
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
        org.junit.Assert.assertNull(workerSlotList16);
        org.junit.Assert.assertNull(workerSlotList17);
        org.junit.Assert.assertNull(workerSlotList18);
        org.junit.Assert.assertNull(workerSlotList19);
        org.junit.Assert.assertNull(workerSlotList20);
        org.junit.Assert.assertNull(workerSlotList21);
        org.junit.Assert.assertNull(workerSlotList22);
        org.junit.Assert.assertNull(workerSlotList23);
    }

    @Test
    public void test1120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1120");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1121");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test1122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1122");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1123");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1124");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1125");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1126");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1127");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1128");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1129");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1130");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies26 = null;
        org.apache.storm.scheduler.Cluster cluster27 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies26, cluster27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1131");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1132");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1133");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap2);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test1134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1134");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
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
    public void test1135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1135");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1136");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1137");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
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
    }

    @Test
    public void test1138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1138");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1139");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1140");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1141");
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
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1142");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1143");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1144");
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
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test1145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1145");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1146");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
    }

    @Test
    public void test1147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1147");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = strMap12.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1148");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1149");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1150");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test1151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1151");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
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
    public void test1152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1152");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1153");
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
    public void test1154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1154");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.apache.storm.scheduler.Topologies topologies24 = null;
        org.apache.storm.scheduler.Cluster cluster25 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies24, cluster25);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1155");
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
    public void test1156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1156");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1157");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap33 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test1158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1158");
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
        evenScheduler0.cleanup();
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
    public void test1159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1159");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList16 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList17 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList18 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList19 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        // The following exception was thrown during execution in test generation
        try {
            java.lang.Class<?> wildcardClass20 = workerSlotList19.getClass();
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"Object.getClass()\" because \"o\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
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
        org.junit.Assert.assertNull(workerSlotList16);
        org.junit.Assert.assertNull(workerSlotList17);
        org.junit.Assert.assertNull(workerSlotList18);
        org.junit.Assert.assertNull(workerSlotList19);
    }

    @Test
    public void test1160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1160");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1161");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1162");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1163");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1164");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1165");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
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
    public void test1166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1166");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1167");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
    }

    @Test
    public void test1168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1168");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1169");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1170");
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
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test1171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1171");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1172");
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
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1173");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1174");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1175");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1176");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1177");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1178");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1179");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1180");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1181");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1182");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1183");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1184");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1185");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1186");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1187");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test1188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1188");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1189");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1190");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1191");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1192");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1193");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1194");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1195");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1196");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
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
    }

    @Test
    public void test1197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1197");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1198");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = strMap19.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1199");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test1200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1200");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test1201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1201");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1202");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1203");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList16 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList17 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList18 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList19 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList20 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList21 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList22 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList23 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList24 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList23);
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
        org.junit.Assert.assertNull(workerSlotList16);
        org.junit.Assert.assertNull(workerSlotList17);
        org.junit.Assert.assertNull(workerSlotList18);
        org.junit.Assert.assertNull(workerSlotList19);
        org.junit.Assert.assertNull(workerSlotList20);
        org.junit.Assert.assertNull(workerSlotList21);
        org.junit.Assert.assertNull(workerSlotList22);
        org.junit.Assert.assertNull(workerSlotList23);
        org.junit.Assert.assertNull(workerSlotList24);
    }

    @Test
    public void test1204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1204");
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
    }

    @Test
    public void test1205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1205");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
    }

    @Test
    public void test1206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1206");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1207");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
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
    public void test1208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1208");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1209");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass33 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass33);
    }

    @Test
    public void test1210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1210");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        java.util.Map<java.lang.String, java.lang.Object> strMap33 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry34 = null;
        evenScheduler0.prepare(strMap33, stormMetricsRegistry34);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies40 = null;
        org.apache.storm.scheduler.Cluster cluster41 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies40, cluster41);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1211");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1212");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test1213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1213");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1214");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1215");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1216");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1217");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1218");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1219");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1220");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1221");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1222");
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1223");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1224");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1225");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1226");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test1227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1227");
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
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1228");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1229");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1230");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1231");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1232");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1233");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1234");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1235");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1236");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1237");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1238");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1239");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1240");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1241");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1242");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1243");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1244");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1245");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1246");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1247");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1248");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies26 = null;
        org.apache.storm.scheduler.Cluster cluster27 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies26, cluster27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test1249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1249");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1250");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass24 = strMap23.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1251");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1252");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1253");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1254");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass24 = strMap23.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1255");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1256");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1257");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1258");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1259");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1260");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1261");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1262");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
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
    public void test1263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1263");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1264");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1265");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1266");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1267");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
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
    }

    @Test
    public void test1268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1268");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1269");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1270");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1271");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1272");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1273");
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
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1274");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1275");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1276");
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
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1277");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass19 = strMap18.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1278");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1279");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1280");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test1281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1281");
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
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1282");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1283");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1284");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1285");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1286");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test1287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1287");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1288");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1289");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = strMap22.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1290");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1291");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1292");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1293");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies14 = null;
        org.apache.storm.scheduler.Cluster cluster15 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies14, cluster15);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1294");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1295");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1296");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1297");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1298");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1299");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test1300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1300");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1301");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1302");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1303");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1304");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1305");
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
    }

    @Test
    public void test1306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1306");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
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
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1307");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1308");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1309");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1310");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1311");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1312");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1313");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1314");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1315");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1316");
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
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1317() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1317");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
    }

    @Test
    public void test1318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1318");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1319");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = strMap20.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1320");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1321");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1322");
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
    }

    @Test
    public void test1323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1323");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1324");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1325");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1326");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1327");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1328");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1329");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1330");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1331");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1332");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test1333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1333");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1334");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1335");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1336");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1337");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1338");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1339");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1340");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap2);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1341");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test1342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1342");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1343");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1344");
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
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1345");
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
    public void test1346() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1346");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1347");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1348() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1348");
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
    public void test1349() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1349");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1350() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1350");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1351() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1351");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1352() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1352");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1353() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1353");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1354() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1354");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1355() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1355");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
    }

    @Test
    public void test1356() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1356");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1357() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1357");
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
    public void test1358() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1358");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1359() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1359");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1360() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1360");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1361() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1361");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1362() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1362");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1363() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1363");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = strMap19.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1364() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1364");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1365() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1365");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList16 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        // The following exception was thrown during execution in test generation
        try {
            java.lang.Class<?> wildcardClass17 = workerSlotList16.getClass();
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"Object.getClass()\" because \"o\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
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
        org.junit.Assert.assertNull(workerSlotList16);
    }

    @Test
    public void test1366() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1366");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        java.util.Map<java.lang.String, java.lang.Object> strMap33 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry34 = null;
        evenScheduler0.prepare(strMap33, stormMetricsRegistry34);
        org.apache.storm.scheduler.Topologies topologies36 = null;
        org.apache.storm.scheduler.Cluster cluster37 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies36, cluster37);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1367() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1367");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1368() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1368");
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
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1369() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1369");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1370() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1370");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1371() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1371");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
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
    }

    @Test
    public void test1372() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1372");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1373() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1373");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test1374() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1374");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1375() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1375");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1376() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1376");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
    public void test1377() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1377");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1378() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1378");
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
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1379() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1379");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1380() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1380");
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
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test1381() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1381");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1382() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1382");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1383() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1383");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1384() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1384");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1385() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1385");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1386() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1386");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test1387() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1387");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1388() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1388");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1389() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1389");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1390() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1390");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1391() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1391");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1392() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1392");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        java.lang.Class<?> wildcardClass30 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(wildcardClass30);
    }

    @Test
    public void test1393() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1393");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1394() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1394");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1395() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1395");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1396() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1396");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test1397() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1397");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.apache.storm.scheduler.Topologies topologies26 = null;
        org.apache.storm.scheduler.Cluster cluster27 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies26, cluster27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test1398() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1398");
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
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1399() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1399");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1400() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1400");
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
    }

    @Test
    public void test1401() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1401");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1402() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1402");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1403() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1403");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = strMap20.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1404() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1404");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1405() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1405");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1406() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1406");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1407() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1407");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1408() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1408");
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
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1409() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1409");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1410() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1410");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1411() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1411");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1412() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1412");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
    }

    @Test
    public void test1413() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1413");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test1414() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1414");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1415() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1415");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1416() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1416");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1417() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1417");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1418() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1418");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1419() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1419");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1420() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1420");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test1421() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1421");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1422() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1422");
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
    public void test1423() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1423");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("", false);
        org.apache.storm.scheduler.Topologies topologies24 = null;
        org.apache.storm.scheduler.Cluster cluster25 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies24, cluster25);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1424() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1424");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        java.util.Map<java.lang.String, java.lang.Object> strMap33 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry34 = null;
        evenScheduler0.prepare(strMap33, stormMetricsRegistry34);
        org.apache.storm.scheduler.Topologies topologies36 = null;
        org.apache.storm.scheduler.Cluster cluster37 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies36, cluster37);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1425() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1425");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1426() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1426");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass19 = strMap18.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1427() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1427");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1428() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1428");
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
    }

    @Test
    public void test1429() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1429");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1430() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1430");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        java.util.Map<java.lang.String, java.lang.Object> strMap33 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry34 = null;
        evenScheduler0.prepare(strMap33, stormMetricsRegistry34);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1431() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1431");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1432() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1432");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass19 = strMap18.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1433() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1433");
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
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1434() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1434");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1435() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1435");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1436() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1436");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1437() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1437");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1438() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1438");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1439() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1439");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies25 = null;
        org.apache.storm.scheduler.Cluster cluster26 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies25, cluster26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1440() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1440");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1441() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1441");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1442() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1442");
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
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1443() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1443");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1444() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1444");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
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
    }

    @Test
    public void test1445() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1445");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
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
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1446() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1446");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1447() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1447");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1448() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1448");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
    }

    @Test
    public void test1449() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1449");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1450() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1450");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1451() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1451");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1452() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1452");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1453() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1453");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1454() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1454");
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
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test1455() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1455");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1456() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1456");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1457() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1457");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1458() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1458");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1459() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1459");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1460() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1460");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test1461() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1461");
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
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1462() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1462");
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
    public void test1463() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1463");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap33 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap34 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry35 = null;
        evenScheduler0.prepare(strMap34, stormMetricsRegistry35);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test1464() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1464");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1465() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1465");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1466() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1466");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1467() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1467");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        java.lang.Class<?> wildcardClass30 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass30);
    }

    @Test
    public void test1468() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1468");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1469() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1469");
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
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test1470() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1470");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1471() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1471");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1472() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1472");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap33 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test1473() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1473");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList15 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList16 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList17 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList18 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList19 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList20 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList21 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList22 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList23 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList24 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList25 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList24);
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
        org.junit.Assert.assertNull(workerSlotList16);
        org.junit.Assert.assertNull(workerSlotList17);
        org.junit.Assert.assertNull(workerSlotList18);
        org.junit.Assert.assertNull(workerSlotList19);
        org.junit.Assert.assertNull(workerSlotList20);
        org.junit.Assert.assertNull(workerSlotList21);
        org.junit.Assert.assertNull(workerSlotList22);
        org.junit.Assert.assertNull(workerSlotList23);
        org.junit.Assert.assertNull(workerSlotList24);
        org.junit.Assert.assertNull(workerSlotList25);
    }

    @Test
    public void test1474() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1474");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
    }

    @Test
    public void test1475() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1475");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1476() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1476");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test1477() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1477");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1478() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1478");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1479() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1479");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1480() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1480");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1481() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1481");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1482() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1482");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1483() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1483");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test1484() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1484");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = strMap8.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1485() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1485");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1486() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1486");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1487() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1487");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1488() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1488");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test1489() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1489");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1490() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1490");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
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
    public void test1491() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1491");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1492() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1492");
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
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1493() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1493");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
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
    }

    @Test
    public void test1494() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1494");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1495() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1495");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass26 = strMap25.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap25);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test1496() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1496");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1497() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1497");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1498() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1498");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1499() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1499");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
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
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1500() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest2.test1500");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
    }
}


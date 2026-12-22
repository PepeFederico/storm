package org.apache.storm.scheduler.evenscheduler.randoop.c0;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class RegressionTest5 {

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
    public void test2501() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2501");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2502() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2502");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2503() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2503");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2504() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2504");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2505() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2505");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2506() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2506");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2507() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2507");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2508() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2508");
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
        java.lang.Class<?> wildcardClass26 = strMap25.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2509() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2509");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2510() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2510");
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
    public void test2511() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2511");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2512() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2512");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test2513() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2513");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2514() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2514");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2515() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2515");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2516() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2516");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2517() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2517");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2518() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2518");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2519() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2519");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2520() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2520");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2521() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2521");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2522() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2522");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = strMap21.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2523() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2523");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2524() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2524");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2525() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2525");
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
    public void test2526() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2526");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2527() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2527");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2528() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2528");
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
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2529() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2529");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test2530() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2530");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2531() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2531");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2532() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2532");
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
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2533() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2533");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2534() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2534");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2535() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2535");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test2536() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2536");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2537() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2537");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2538() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2538");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2539() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2539");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2540() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2540");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2541() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2541");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2542() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2542");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2543() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2543");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2544() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2544");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test2545() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2545");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
    }

    @Test
    public void test2546() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2546");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2547() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2547");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2548() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2548");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2549() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2549");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2550() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2550");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2551() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2551");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2552() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2552");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2553() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2553");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2554() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2554");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2555() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2555");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap36 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry37 = null;
        evenScheduler0.prepare(strMap36, stormMetricsRegistry37);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2556() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2556");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2557() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2557");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2558() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2558");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2559() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2559");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2560() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2560");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2561() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2561");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2562() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2562");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2563() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2563");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2564() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2564");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap36 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap37 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap36);
        org.junit.Assert.assertNotNull(strMap37);
    }

    @Test
    public void test2565() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2565");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2566() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2566");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2567() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2567");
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2568() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2568");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2569() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2569");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2570() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2570");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2571() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2571");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = strMap8.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2572() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2572");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2573() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2573");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2574() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2574");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2575() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2575");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2576() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2576");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2577() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2577");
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
        org.apache.storm.scheduler.Topologies topologies21 = null;
        org.apache.storm.scheduler.Cluster cluster22 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies21, cluster22);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2578() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2578");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2579() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2579");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2580() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2580");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2581() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2581");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2582() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2582");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2583() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2583");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2584() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2584");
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
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2585() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2585");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2586() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2586");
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
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2587() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2587");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = strMap21.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2588() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2588");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2589() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2589");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2590() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2590");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test2591() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2591");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2592() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2592");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2593() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2593");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2594() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2594");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2595() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2595");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2596() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2596");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2597() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2597");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2598() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2598");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2599() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2599");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2600() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2600");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap40 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap40);
    }

    @Test
    public void test2601() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2601");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        org.apache.storm.scheduler.Topologies topologies34 = null;
        org.apache.storm.scheduler.Cluster cluster35 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies34, cluster35);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2602() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2602");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2603() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2603");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2604() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2604");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2605() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2605");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2606() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2606");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2607() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2607");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2608() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2608");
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
    public void test2609() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2609");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2610() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2610");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2611() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2611");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2612() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2612");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test2613() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2613");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2614() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2614");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2615() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2615");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2616() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2616");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2617() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2617");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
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
    public void test2618() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2618");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2619() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2619");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2620() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2620");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2621() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2621");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2622() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2622");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2623() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2623");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test2624() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2624");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2625() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2625");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2626() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2626");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2627() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2627");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2628() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2628");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2629() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2629");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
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
    }

    @Test
    public void test2630() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2630");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies31 = null;
        org.apache.storm.scheduler.Cluster cluster32 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies31, cluster32);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2631() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2631");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = strMap10.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2632() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2632");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2633() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2633");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2634() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2634");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2635() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2635");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2636() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2636");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2637() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2637");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2638() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2638");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2639() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2639");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = strMap10.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2640() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2640");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2641() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2641");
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
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2642() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2642");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2643() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2643");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2644() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2644");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2645() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2645");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
    }

    @Test
    public void test2646() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2646");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2647() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2647");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test2648() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2648");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2649() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2649");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2650() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2650");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2651() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2651");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2652() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2652");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2653() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2653");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass33 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(wildcardClass33);
    }

    @Test
    public void test2654() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2654");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2655() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2655");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap33 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap34 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry35 = null;
        evenScheduler0.prepare(strMap34, stormMetricsRegistry35);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test2656() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2656");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2657() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2657");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2658() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2658");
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
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2659() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2659");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2660() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2660");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2661() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2661");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test2662() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2662");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2663() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2663");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2664() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2664");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2665() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2665");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2666() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2666");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2667() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2667");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2668() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2668");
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
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2669() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2669");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2670() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2670");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    }

    @Test
    public void test2671() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2671");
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
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2672() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2672");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList25 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList26 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList27 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList28 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList29 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList30 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList31 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList32 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList31);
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
        org.junit.Assert.assertNull(workerSlotList26);
        org.junit.Assert.assertNull(workerSlotList27);
        org.junit.Assert.assertNull(workerSlotList28);
        org.junit.Assert.assertNull(workerSlotList29);
        org.junit.Assert.assertNull(workerSlotList30);
        org.junit.Assert.assertNull(workerSlotList31);
        org.junit.Assert.assertNull(workerSlotList32);
    }

    @Test
    public void test2673() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2673");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2674() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2674");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test2675() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2675");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2676() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2676");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2677() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2677");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2678() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2678");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2679() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2679");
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
    }

    @Test
    public void test2680() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2680");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2681() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2681");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2682() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2682");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2683() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2683");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap25);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test2684() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2684");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2685() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2685");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2686() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2686");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test2687() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2687");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test2688() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2688");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2689() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2689");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2690() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2690");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2691() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2691");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2692() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2692");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2693() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2693");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test2694() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2694");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2695() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2695");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2696() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2696");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2697() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2697");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2698() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2698");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2699() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2699");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2700() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2700");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2701() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2701");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2702() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2702");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
    }

    @Test
    public void test2703() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2703");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test2704() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2704");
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
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2705() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2705");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = strMap19.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2706() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2706");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2707() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2707");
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
    public void test2708() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2708");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2709() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2709");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2710() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2710");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2711() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2711");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2712() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2712");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test2713() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2713");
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
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2714() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2714");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2715() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2715");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2716() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2716");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2717() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2717");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2718() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2718");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2719() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2719");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2720() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2720");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2721() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2721");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2722() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2722");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2723() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2723");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2724() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2724");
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2725() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2725");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2726() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2726");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2727() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2727");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2728() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2728");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2729() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2729");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2730() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2730");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2731() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2731");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2732() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2732");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2733() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2733");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2734() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2734");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2735() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2735");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2736() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2736");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2737() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2737");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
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
    }

    @Test
    public void test2738() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2738");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2739() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2739");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2740() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2740");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2741() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2741");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2742() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2742");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2743() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2743");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2744() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2744");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test2745() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2745");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2746() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2746");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2747() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2747");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2748() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2748");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2749() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2749");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2750() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2750");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2751() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2751");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2752() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2752");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2753() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2753");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2754() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2754");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2755() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2755");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2756() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2756");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2757() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2757");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test2758() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2758");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2759() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2759");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2760() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2760");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2761() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2761");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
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
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test2762() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2762");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        java.lang.Class<?> wildcardClass28 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass28);
    }

    @Test
    public void test2763() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2763");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2764() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2764");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2765() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2765");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2766() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2766");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2767() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2767");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2768() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2768");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
    }

    @Test
    public void test2769() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2769");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2770() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2770");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test2771() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2771");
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
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2772() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2772");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2773() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2773");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2774() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2774");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2775() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2775");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2776() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2776");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2777() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2777");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2778() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2778");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2779() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2779");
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
    public void test2780() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2780");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2781() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2781");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2782() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2782");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2783() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2783");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2784() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2784");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2785() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2785");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2786() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2786");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2787() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2787");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2788() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2788");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2789() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2789");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass29 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass29);
    }

    @Test
    public void test2790() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2790");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2791() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2791");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2792() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2792");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2793() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2793");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test2794() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2794");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2795() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2795");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test2796() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2796");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2797() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2797");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2798() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2798");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2799() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2799");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2800() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2800");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2801() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2801");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2802() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2802");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2803() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2803");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2804() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2804");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = strMap8.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2805() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2805");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2806() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2806");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2807() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2807");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2808() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2808");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        java.util.Map<java.lang.String, java.lang.Object> strMap34 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry35 = null;
        evenScheduler0.prepare(strMap34, stormMetricsRegistry35);
        java.lang.Class<?> wildcardClass37 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(wildcardClass37);
    }

    @Test
    public void test2809() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2809");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test2810() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2810");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2811() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2811");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2812() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2812");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2813() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2813");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2814() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2814");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2815() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2815");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
    }

    @Test
    public void test2816() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2816");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2817() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2817");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2818() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2818");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2819() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2819");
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
    }

    @Test
    public void test2820() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2820");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        java.util.Map<java.lang.String, java.lang.Object> strMap34 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry35 = null;
        evenScheduler0.prepare(strMap34, stormMetricsRegistry35);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2821() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2821");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2822() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2822");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies26 = null;
        org.apache.storm.scheduler.Cluster cluster27 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies26, cluster27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2823() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2823");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2824() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2824");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2825() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2825");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2826() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2826");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2827() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2827");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
    }

    @Test
    public void test2828() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2828");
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
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2829() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2829");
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
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2830() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2830");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2831() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2831");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap36 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap36);
    }

    @Test
    public void test2832() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2832");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2833() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2833");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test2834() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2834");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2835() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2835");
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
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2836() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2836");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2837() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2837");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass30 = strMap29.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(wildcardClass30);
    }

    @Test
    public void test2838() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2838");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2839() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2839");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList25 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList26 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList27 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList28 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList29 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList30 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList31 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList30);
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
        org.junit.Assert.assertNull(workerSlotList26);
        org.junit.Assert.assertNull(workerSlotList27);
        org.junit.Assert.assertNull(workerSlotList28);
        org.junit.Assert.assertNull(workerSlotList29);
        org.junit.Assert.assertNull(workerSlotList30);
        org.junit.Assert.assertNull(workerSlotList31);
    }

    @Test
    public void test2840() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2840");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2841() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2841");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = strMap19.getClass();
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2842() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2842");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies29 = null;
        org.apache.storm.scheduler.Cluster cluster30 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies29, cluster30);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2843() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2843");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2844() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2844");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2845() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2845");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2846() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2846");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2847() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2847");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test2848() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2848");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2849() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2849");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2850() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2850");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2851() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2851");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2852() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2852");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2853() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2853");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2854() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2854");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2855() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2855");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2856() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2856");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2857() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2857");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2858() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2858");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2859() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2859");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2860() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2860");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2861() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2861");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2862() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2862");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2863() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2863");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2864() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2864");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2865() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2865");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2866() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2866");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2867() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2867");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2868() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2868");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2869() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2869");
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
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2870() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2870");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2871() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2871");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2872() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2872");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2873() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2873");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2874() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2874");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2875() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2875");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2876() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2876");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2877() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2877");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList25 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList26 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList27 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList28 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList29 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList30 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList31 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList32 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList33 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList34 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList35 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList34);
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
        org.junit.Assert.assertNull(workerSlotList26);
        org.junit.Assert.assertNull(workerSlotList27);
        org.junit.Assert.assertNull(workerSlotList28);
        org.junit.Assert.assertNull(workerSlotList29);
        org.junit.Assert.assertNull(workerSlotList30);
        org.junit.Assert.assertNull(workerSlotList31);
        org.junit.Assert.assertNull(workerSlotList32);
        org.junit.Assert.assertNull(workerSlotList33);
        org.junit.Assert.assertNull(workerSlotList34);
        org.junit.Assert.assertNull(workerSlotList35);
    }

    @Test
    public void test2878() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2878");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2879() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2879");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2880() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2880");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
    }

    @Test
    public void test2881() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2881");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2882() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2882");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test2883() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2883");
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
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2884() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2884");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2885() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2885");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2886() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2886");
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
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2887() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2887");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2888() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2888");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = strMap22.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2889() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2889");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2890() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2890");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2891() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2891");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies33 = null;
        org.apache.storm.scheduler.Cluster cluster34 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies33, cluster34);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test2892() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2892");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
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
    }

    @Test
    public void test2893() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2893");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2894() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2894");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2895() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2895");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2896() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2896");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2897() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2897");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2898() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2898");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2899() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2899");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2900() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2900");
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
        org.apache.storm.scheduler.Topologies topologies25 = null;
        org.apache.storm.scheduler.Cluster cluster26 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies25, cluster26);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2901() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2901");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2902() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2902");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2903() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2903");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2904() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2904");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList25 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList26 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList27 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList28 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList29 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList30 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList29);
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
        org.junit.Assert.assertNull(workerSlotList26);
        org.junit.Assert.assertNull(workerSlotList27);
        org.junit.Assert.assertNull(workerSlotList28);
        org.junit.Assert.assertNull(workerSlotList29);
        org.junit.Assert.assertNull(workerSlotList30);
    }

    @Test
    public void test2905() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2905");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test2906() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2906");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2907() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2907");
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
    public void test2908() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2908");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2909() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2909");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2910() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2910");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2911() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2911");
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
        java.lang.Class<?> wildcardClass22 = workerSlotList1.getClass();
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
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2912() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2912");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2913() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2913");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2914() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2914");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2915() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2915");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2916() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2916");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2917() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2917");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2918() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2918");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2919() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2919");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2920() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2920");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2921() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2921");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    }

    @Test
    public void test2922() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2922");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2923() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2923");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2924() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2924");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2925() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2925");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2926() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2926");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2927() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2927");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2928() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2928");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2929() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2929");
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
        java.lang.Class<?> wildcardClass40 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
        org.junit.Assert.assertNotNull(wildcardClass40);
    }

    @Test
    public void test2930() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2930");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2931() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2931");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2932() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2932");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2933() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2933");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2934() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2934");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2935() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2935");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies33 = null;
        org.apache.storm.scheduler.Cluster cluster34 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies33, cluster34);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2936() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2936");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2937() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2937");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
    }

    @Test
    public void test2938() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2938");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2939() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2939");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2940() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2940");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2941() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2941");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2942() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2942");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2943() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2943");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2944() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2944");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2945() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2945");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2946() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2946");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList25 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList26 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList27 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList28 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList29 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList30 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList31 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList32 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList33 = org.apache.storm.scheduler.EvenScheduler.sortSlots((java.util.List<org.apache.storm.scheduler.WorkerSlot>) workerSlotList1);
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList34 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList33);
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
        org.junit.Assert.assertNull(workerSlotList26);
        org.junit.Assert.assertNull(workerSlotList27);
        org.junit.Assert.assertNull(workerSlotList28);
        org.junit.Assert.assertNull(workerSlotList29);
        org.junit.Assert.assertNull(workerSlotList30);
        org.junit.Assert.assertNull(workerSlotList31);
        org.junit.Assert.assertNull(workerSlotList32);
        org.junit.Assert.assertNull(workerSlotList33);
        org.junit.Assert.assertNull(workerSlotList34);
    }

    @Test
    public void test2947() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2947");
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2948() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2948");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2949() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2949");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2950() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2950");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2951() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest5.test2951");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap25);
    }
}


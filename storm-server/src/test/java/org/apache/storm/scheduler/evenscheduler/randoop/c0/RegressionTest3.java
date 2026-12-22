package org.apache.storm.scheduler.evenscheduler.randoop.c0;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class RegressionTest3 {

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
    public void test1501() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1501");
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
    }

    @Test
    public void test1502() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1502");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1503() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1503");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1504() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1504");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
    }

    @Test
    public void test1505() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1505");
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
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1506() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1506");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1507() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1507");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1508() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1508");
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
    public void test1509() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1509");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1510() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1510");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1511() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1511");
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
    public void test1512() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1512");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1513() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1513");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1514() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1514");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1515() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1515");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass24 = strMap23.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1516() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1516");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1517() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1517");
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
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1518() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1518");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1519() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1519");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
    }

    @Test
    public void test1520() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1520");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1521() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1521");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1522() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1522");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1523() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1523");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1524() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1524");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap32 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry33 = null;
        evenScheduler0.prepare(strMap32, stormMetricsRegistry33);
        java.util.Map<java.lang.String, java.lang.Object> strMap35 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry36 = null;
        evenScheduler0.prepare(strMap35, stormMetricsRegistry36);
        java.lang.Class<?> wildcardClass38 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass38);
    }

    @Test
    public void test1525() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1525");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1526() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1526");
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
    public void test1527() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1527");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1528() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1528");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1529() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1529");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1530() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1530");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1531() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1531");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
    }

    @Test
    public void test1532() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1532");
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
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1533() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1533");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1534() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1534");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1535() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1535");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1536() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1536");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test1537() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1537");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1538() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1538");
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
        org.apache.storm.scheduler.Topologies topologies30 = null;
        org.apache.storm.scheduler.Cluster cluster31 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies30, cluster31);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test1539() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1539");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1540() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1540");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1541() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1541");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1542() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1542");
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
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test1543() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1543");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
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
    public void test1544() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1544");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1545() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1545");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1546() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1546");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1547() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1547");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1548() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1548");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1549() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1549");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1550() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1550");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1551() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1551");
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
        java.lang.Class<?> wildcardClass37 = strMap36.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap36);
        org.junit.Assert.assertNotNull(wildcardClass37);
    }

    @Test
    public void test1552() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1552");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1553() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1553");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1554() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1554");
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
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1555() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1555");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1556() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1556");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test1557() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1557");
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
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1558() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1558");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1559() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1559");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1560() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1560");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1561() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1561");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1562() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1562");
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
    public void test1563() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1563");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1564() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1564");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1565() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1565");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1566() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1566");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1567() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1567");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1568() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1568");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1569() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1569");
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
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1570() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1570");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1571() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1571");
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
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1572() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1572");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1573() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1573");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1574() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1574");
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
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1575() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1575");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1576() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1576");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1577() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1577");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1578() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1578");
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
        java.lang.Class<?> wildcardClass28 = strMap27.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(wildcardClass28);
    }

    @Test
    public void test1579() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1579");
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1580() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1580");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test1581() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1581");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = strMap10.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1582() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1582");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
    }

    @Test
    public void test1583() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1583");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1584() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1584");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test1585() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1585");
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
        java.lang.Class<?> wildcardClass30 = strMap29.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(wildcardClass30);
    }

    @Test
    public void test1586() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1586");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1587() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1587");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1588() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1588");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1589() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1589");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1590() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1590");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1591() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1591");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test1592() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1592");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
    }

    @Test
    public void test1593() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1593");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1594() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1594");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1595() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1595");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1596() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1596");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1597() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1597");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1598() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1598");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1599() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1599");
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
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1600() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1600");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1601() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1601");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1602() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1602");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1603() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1603");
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
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1604() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1604");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1605() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1605");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1606() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1606");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies24 = null;
        org.apache.storm.scheduler.Cluster cluster25 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies24, cluster25);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1607() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1607");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1608() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1608");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1609() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1609");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1610() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1610");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1611() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1611");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1612() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1612");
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
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1613() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1613");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1614() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1614");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1615() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1615");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1616() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1616");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1617() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1617");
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
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test1618() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1618");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1619() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1619");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1620() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1620");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1621() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1621");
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
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test1622() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1622");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1623() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1623");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test1624() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1624");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1625() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1625");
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
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1626() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1626");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1627() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1627");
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
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1628() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1628");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1629() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1629");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1630() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1630");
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
    public void test1631() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1631");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1632() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1632");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1633() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1633");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1634() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1634");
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
        org.apache.storm.scheduler.Topologies topologies27 = null;
        org.apache.storm.scheduler.Cluster cluster28 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies27, cluster28);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1635() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1635");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1636() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1636");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1637() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1637");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1638() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1638");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1639() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1639");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1640() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1640");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test1641() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1641");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1642() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1642");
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
    public void test1643() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1643");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1644() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1644");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1645() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1645");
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
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1646() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1646");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1647() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1647");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1648() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1648");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1649() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1649");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1650() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1650");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1651() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1651");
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
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1652() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1652");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1653() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1653");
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
        java.lang.Class<?> wildcardClass20 = strMap19.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1654() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1654");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1655() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1655");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1656() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1656");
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
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test1657() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1657");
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
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1658() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1658");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1659() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1659");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1660() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1660");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1661() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1661");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1662() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1662");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1663() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1663");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1664() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1664");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1665() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1665");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1666() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1666");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1667() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1667");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass7 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1668() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1668");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1669() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1669");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1670() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1670");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1671() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1671");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test1672() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1672");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.apache.storm.scheduler.Topologies topologies26 = null;
        org.apache.storm.scheduler.Cluster cluster27 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies26, cluster27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1673() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1673");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1674() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1674");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1675() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1675");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1676() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1676");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1677() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1677");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1678() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1678");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1679() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1679");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1680() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1680");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1681() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1681");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1682() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1682");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1683() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1683");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1684() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1684");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1685() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1685");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1686() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1686");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1687() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1687");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1688() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1688");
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
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1689() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1689");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1690() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1690");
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
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1691() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1691");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1692() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1692");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1693() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1693");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1694() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1694");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
    }

    @Test
    public void test1695() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1695");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1696() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1696");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test1697() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1697");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1698() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1698");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass25 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test1699() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1699");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1700() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1700");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1701() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1701");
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
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1702() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1702");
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
    public void test1703() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1703");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1704() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1704");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1705() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1705");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry30 = null;
        evenScheduler0.prepare(strMap29, stormMetricsRegistry30);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1706() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1706");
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
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1707() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1707");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1708() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1708");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1709() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1709");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test1710() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1710");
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
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1711() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1711");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1712() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1712");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1713() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1713");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1714() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1714");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1715() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1715");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1716() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1716");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1717() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1717");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1718() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1718");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test1719() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1719");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass6 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass6);
    }

    @Test
    public void test1720() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1720");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1721() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1721");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1722() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1722");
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
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1723() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1723");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1724() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1724");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1725() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1725");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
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
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1726() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1726");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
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
    }

    @Test
    public void test1727() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1727");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1728() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1728");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1729() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1729");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1730() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1730");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1731() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1731");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass16 = strMap15.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1732() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1732");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1733() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1733");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1734() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1734");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test1735() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1735");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1736() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1736");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1737() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1737");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1738() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1738");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test1739() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1739");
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
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1740() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1740");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1741() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1741");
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
        org.apache.storm.scheduler.Topologies topologies24 = null;
        org.apache.storm.scheduler.Cluster cluster25 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies24, cluster25);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1742() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1742");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1743() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1743");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1744() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1744");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1745() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1745");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1746() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1746");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1747() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1747");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1748() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1748");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1749() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1749");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test1750() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1750");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1751() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1751");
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
    }

    @Test
    public void test1752() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1752");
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
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1753() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1753");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1754() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1754");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
    }

    @Test
    public void test1755() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1755");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    public void test1756() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1756");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1757() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1757");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1758() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1758");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1759() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1759");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1760() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1760");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1761() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1761");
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
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1762() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1762");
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
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1763() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1763");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1764() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1764");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test1765() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1765");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test1766() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1766");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1767() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1767");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1768() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1768");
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1769() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1769");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1770() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1770");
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
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1771() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1771");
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
        java.lang.Class<?> wildcardClass19 = workerSlotList1.getClass();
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
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1772() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1772");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1773() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1773");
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
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1774() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1774");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1775() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1775");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1776() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1776");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1777() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1777");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1778() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1778");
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
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1779() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1779");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1780() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1780");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1781() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1781");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1782() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1782");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList26 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList25);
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
    }

    @Test
    public void test1783() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1783");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1784() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1784");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies35 = null;
        org.apache.storm.scheduler.Cluster cluster36 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies35, cluster36);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test1785() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1785");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1786() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1786");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1787() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1787");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1788() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1788");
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1789() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1789");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1790() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1790");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap30 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap30);
    }

    @Test
    public void test1791() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1791");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1792() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1792");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1793() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1793");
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
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1794() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1794");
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
    }

    @Test
    public void test1795() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1795");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1796() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1796");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1797() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1797");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1798() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1798");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1799() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1799");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1800() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1800");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1801() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1801");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1802() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1802");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1803() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1803");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1804() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1804");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1805() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1805");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1806() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1806");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1807() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1807");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1808() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1808");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test1809() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1809");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1810() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1810");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test1811() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1811");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test1812() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1812");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1813() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1813");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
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
    public void test1814() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1814");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1815() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1815");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1816() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1816");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1817() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1817");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1818() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1818");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1819() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1819");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1820() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1820");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1821() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1821");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1822() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1822");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1823() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1823");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test1824() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1824");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1825() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1825");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test1826() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1826");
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
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1827() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1827");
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
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1828() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1828");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1829() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1829");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1830() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1830");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1831() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1831");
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
    public void test1832() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1832");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1833() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1833");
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
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test1834() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1834");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1835() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1835");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap33 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry34 = null;
        evenScheduler0.prepare(strMap33, stormMetricsRegistry34);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1836() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1836");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1837() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1837");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test1838() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1838");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1839() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1839");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1840() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1840");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1841() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1841");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass24 = strMap23.getClass();
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1842() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1842");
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
    }

    @Test
    public void test1843() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1843");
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
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1844() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1844");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1845() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1845");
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
    public void test1846() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1846");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1847() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1847");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1848() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1848");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
    }

    @Test
    public void test1849() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1849");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1850() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1850");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1851() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1851");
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
        org.apache.storm.scheduler.Topologies topologies22 = null;
        org.apache.storm.scheduler.Cluster cluster23 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies22, cluster23);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1852() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1852");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1853() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1853");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1854() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1854");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
    }

    @Test
    public void test1855() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1855");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1856() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1856");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1857() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1857");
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
        org.apache.storm.scheduler.Topologies topologies31 = null;
        org.apache.storm.scheduler.Cluster cluster32 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies31, cluster32);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test1858() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1858");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1859() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1859");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1860() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1860");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1861() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1861");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test1862() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1862");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1863() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1863");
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
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1864() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1864");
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
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1865() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1865");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1866() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1866");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1867() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1867");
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1868() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1868");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap29);
    }

    @Test
    public void test1869() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1869");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1870() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1870");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1871() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1871");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1872() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1872");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1873() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1873");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1874() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1874");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
    }

    @Test
    public void test1875() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1875");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass5 = strMap4.getClass();
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test1876() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1876");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1877() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1877");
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
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1878() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1878");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1879() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1879");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test1880() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1880");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1881() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1881");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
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
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1882() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1882");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1883() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1883");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1884() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1884");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1885() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1885");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1886() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1886");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1887() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1887");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1888() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1888");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1889() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1889");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies32 = null;
        org.apache.storm.scheduler.Cluster cluster33 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies32, cluster33);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
    }

    @Test
    public void test1890() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1890");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1891() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1891");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1892() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1892");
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
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1893() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1893");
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
        org.apache.storm.scheduler.Topologies topologies18 = null;
        org.apache.storm.scheduler.Cluster cluster19 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies18, cluster19);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1894() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1894");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1895() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1895");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1896() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1896");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1897() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1897");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1898() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1898");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1899() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1899");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1900() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1900");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1901() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1901");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass38 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass38);
    }

    @Test
    public void test1902() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1902");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1903() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1903");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1904() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1904");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1905() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1905");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1906() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1906");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1907() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1907");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1908() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1908");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1909() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1909");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1910() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1910");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test1911() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1911");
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
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1912() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1912");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1913() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1913");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test1914() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1914");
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
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1915() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1915");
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
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1916() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1916");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1917() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1917");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
    }

    @Test
    public void test1918() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1918");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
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
    }

    @Test
    public void test1919() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1919");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
    }

    @Test
    public void test1920() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1920");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1921() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1921");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1922() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1922");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1923() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1923");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1924() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1924");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test1925() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1925");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1926() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1926");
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
    }

    @Test
    public void test1927() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1927");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1928() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1928");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1929() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1929");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1930() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1930");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1931() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1931");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1932() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1932");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test1933() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1933");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
    }

    @Test
    public void test1934() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1934");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1935() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1935");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1936() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1936");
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
    }

    @Test
    public void test1937() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1937");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1938() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1938");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1939() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1939");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1940() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1940");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test1941() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1941");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test1942() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1942");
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
    }

    @Test
    public void test1943() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1943");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test1944() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1944");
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
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1945() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1945");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test1946() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1946");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1947() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1947");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1948() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1948");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1949() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1949");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test1950() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1950");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test1951() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1951");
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
    }

    @Test
    public void test1952() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1952");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test1953() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1953");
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
    }

    @Test
    public void test1954() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1954");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test1955() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1955");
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
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test1956() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1956");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1957() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1957");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1958() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1958");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test1959() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1959");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1960() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1960");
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
    public void test1961() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1961");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1962() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1962");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1963() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1963");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1964() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1964");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1965() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1965");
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
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1966() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1966");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
    }

    @Test
    public void test1967() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1967");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1968() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1968");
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
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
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
    public void test1969() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1969");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test1970() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1970");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test1971() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1971");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test1972() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1972");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1973() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1973");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap2);
    }

    @Test
    public void test1974() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1974");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = strMap22.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1975() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1975");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test1976() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1976");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test1977() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1977");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test1978() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1978");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test1979() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1979");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1980() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1980");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1981() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1981");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test1982() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1982");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test1983() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1983");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap29 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap34 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(strMap34);
    }

    @Test
    public void test1984() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1984");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass10 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test1985() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1985");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.lang.Class<?> wildcardClass16 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass16);
    }

    @Test
    public void test1986() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1986");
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
        java.lang.Class<?> wildcardClass37 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass37);
    }

    @Test
    public void test1987() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1987");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1988() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1988");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test1989() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1989");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test1990() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1990");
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
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1991() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1991");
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
    }

    @Test
    public void test1992() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1992");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test1993() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1993");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test1994() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1994");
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
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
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
    public void test1995() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1995");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test1996() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1996");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1997() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1997");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1998() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1998");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test1999() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1999");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2000() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test2000");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }
}


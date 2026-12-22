package org.apache.storm.scheduler.evenscheduler.randoop.c0;

import org.junit.FixMethodOrder;
import org.junit.Test;
import org.junit.runners.MethodSorters;

@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class RegressionTest4 {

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
    public void test2001() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2001");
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
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2002");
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
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2003");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2004");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test2005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2005");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2006");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2007");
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
    public void test2008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2008");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2009");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2010");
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
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2011");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2012");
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
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2013");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2014");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass17 = strMap16.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2015");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2016");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2017");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2018");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2019");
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
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2020");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2021");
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
    public void test2022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2022");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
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
    public void test2023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2023");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test2024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2024");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2025");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2026");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2027");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2028");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap30 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass31 = strMap30.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap30);
        org.junit.Assert.assertNotNull(wildcardClass31);
    }

    @Test
    public void test2029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2029");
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
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2030");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2031");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
    public void test2032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2032");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2033");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2034");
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
    }

    @Test
    public void test2035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2035");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2036");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2037");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2038");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass5 = strMap4.getClass();
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(wildcardClass5);
    }

    @Test
    public void test2039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2039");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2040");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2041");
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
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2042");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2043");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        org.apache.storm.scheduler.Topologies topologies28 = null;
        org.apache.storm.scheduler.Cluster cluster29 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies28, cluster29);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2044");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2045");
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
        org.apache.storm.scheduler.Topologies topologies15 = null;
        org.apache.storm.scheduler.Cluster cluster16 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies15, cluster16);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2046");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2047");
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
    public void test2048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2048");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2049");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2050");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2051");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2052");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2053");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2054");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2055");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2056");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2057");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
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
    public void test2058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2058");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2059");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2060");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2061");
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
    public void test2062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2062");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
    }

    @Test
    public void test2063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2063");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap36);
    }

    @Test
    public void test2064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2064");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2065");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2066");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2067");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
    }

    @Test
    public void test2068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2068");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap31 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap32 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry33 = null;
        evenScheduler0.prepare(strMap32, stormMetricsRegistry33);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap30);
        org.junit.Assert.assertNotNull(strMap31);
    }

    @Test
    public void test2069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2069");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2070");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
    }

    @Test
    public void test2071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2071");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass21 = strMap20.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2072");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2073");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2074");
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
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2075");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2076");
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
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2077");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2078");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2079");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2080");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2081");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2082");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2083");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2084");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2085");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2086");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2087");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2088");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList27 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList26);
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
    }

    @Test
    public void test2089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2089");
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
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2090");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2091");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2092");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2093");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2094");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2095");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2096");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2097");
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
        org.apache.storm.scheduler.Topologies topologies23 = null;
        org.apache.storm.scheduler.Cluster cluster24 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies23, cluster24);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2098");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
    }

    @Test
    public void test2099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2099");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2100");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2101");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2102");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass27 = strMap26.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test2103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2103");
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2104");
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
    public void test2105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2105");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2106");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2107");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2108");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test2109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2109");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2110");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2111");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
    }

    @Test
    public void test2112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2112");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2113");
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2114");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2115");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2116");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2117");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
    }

    @Test
    public void test2118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2118");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap34 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
        org.junit.Assert.assertNotNull(strMap34);
    }

    @Test
    public void test2119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2119");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2120");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2121");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2122");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2123");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2124");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2125");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2126");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap2 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap2);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2127");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2128");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap8 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry9 = null;
        evenScheduler0.prepare(strMap8, stormMetricsRegistry9);
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2129");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.apache.storm.scheduler.Topologies topologies30 = null;
        org.apache.storm.scheduler.Cluster cluster31 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies30, cluster31);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2130");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2131");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2132");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2133");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2134");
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
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2135");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2136");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2137");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2138");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2139");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2140");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2141");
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
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2142");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2143");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2144");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2145");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2146");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2147");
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
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2148");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
    }

    @Test
    public void test2149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2149");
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
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2150");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2151");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2152");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2153");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2154");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        java.lang.Class<?> wildcardClass28 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass28);
    }

    @Test
    public void test2155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2155");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass9 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2156");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2157");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2158");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2159");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2160");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test2161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2161");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass28 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass28);
    }

    @Test
    public void test2162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2162");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2163");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
    }

    @Test
    public void test2164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2164");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2165");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2166");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2167");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2168");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2169");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2170");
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2171");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2172");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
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
    }

    @Test
    public void test2173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2173");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2174");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass28 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(wildcardClass28);
    }

    @Test
    public void test2175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2175");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2176");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2177");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2178");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2179");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2180");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2181");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2182");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2183");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2184");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.lang.Object> strMap5 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry6 = null;
        evenScheduler0.prepare(strMap5, stormMetricsRegistry6);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2185");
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
    public void test2186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2186");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2187");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2188");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2189");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap28 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2190");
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
    public void test2191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2191");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2192");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test2193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2193");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2194");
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
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2195");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2196");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2197");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2198");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2199");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2200");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2201");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2202");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2203");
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
        org.apache.storm.scheduler.Topologies topologies26 = null;
        org.apache.storm.scheduler.Cluster cluster27 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies26, cluster27);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2204");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2205");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2206");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2207");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2208");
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
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2209");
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
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2210");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2211");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2212");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2213");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2214");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2215");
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2216");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass28 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(wildcardClass28);
    }

    @Test
    public void test2217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2217");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2218");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList28 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList27);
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
    }

    @Test
    public void test2219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2219");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2220");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
    }

    @Test
    public void test2221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2221");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2222");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test2223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2223");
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
    public void test2224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2224");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2225");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    }

    @Test
    public void test2226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2226");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap31 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass32 = strMap31.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(strMap31);
        org.junit.Assert.assertNotNull(wildcardClass32);
    }

    @Test
    public void test2227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2227");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2228");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2229");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = strMap21.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2230");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2231");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2232");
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
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2233");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2234");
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
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2235");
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
        org.apache.storm.scheduler.Topologies topologies29 = null;
        org.apache.storm.scheduler.Cluster cluster30 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies29, cluster30);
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
    public void test2236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2236");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2237");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2238");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2239");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2240");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2241");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass14 = strMap13.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2242");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2243");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2244");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2245");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = strMap22.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2246");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test2247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2247");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test2248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2248");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2249");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap38 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(strMap38);
    }

    @Test
    public void test2250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2250");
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2251");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2252");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2253");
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
    public void test2254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2254");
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
        java.lang.Class<?> wildcardClass15 = strMap14.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2255");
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
        evenScheduler0.cleanup();
        org.apache.storm.scheduler.Topologies topologies34 = null;
        org.apache.storm.scheduler.Cluster cluster35 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies34, cluster35);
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
    public void test2256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2256");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2257");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2258");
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
        java.lang.Class<?> wildcardClass29 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(wildcardClass29);
    }

    @Test
    public void test2259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2259");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2260");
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2261");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2262");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2263");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2264");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test2265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2265");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2266");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass26 = strMap25.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap25);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2267");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap30 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry31 = null;
        evenScheduler0.prepare(strMap30, stormMetricsRegistry31);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap33 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test2268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2268");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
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
    public void test2269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2269");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2270");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
    }

    @Test
    public void test2271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2271");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2272");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2273");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap10 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry11 = null;
        evenScheduler0.prepare(strMap10, stormMetricsRegistry11);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2274");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test2275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2275");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test2276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2276");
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
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2277");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2278");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2279");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.lang.Object> strMap9 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry10 = null;
        evenScheduler0.prepare(strMap9, stormMetricsRegistry10);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2280");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2281");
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
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2282");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2283");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2284");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2285");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
    }

    @Test
    public void test2286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2286");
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
    public void test2287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2287");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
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
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2288");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2289");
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
        java.lang.Class<?> wildcardClass24 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass24);
    }

    @Test
    public void test2290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2290");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2291");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2292");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        evenScheduler0.nodeAssignmentSent("", true);
        org.apache.storm.scheduler.Topologies topologies20 = null;
        org.apache.storm.scheduler.Cluster cluster21 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies20, cluster21);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2293");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2294");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap14 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry15 = null;
        evenScheduler0.prepare(strMap14, stormMetricsRegistry15);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
    }

    @Test
    public void test2295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2295");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2296");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2297");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.apache.storm.scheduler.Topologies topologies30 = null;
        org.apache.storm.scheduler.Cluster cluster31 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies30, cluster31);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2298");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = strMap21.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2299");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2300");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass8 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(wildcardClass8);
    }

    @Test
    public void test2301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2301");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2302");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.apache.storm.scheduler.Topologies topologies29 = null;
        org.apache.storm.scheduler.Cluster cluster30 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies29, cluster30);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2303");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2304");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2305");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2306");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2307");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2308");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2309");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap30 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass31 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap30);
        org.junit.Assert.assertNotNull(wildcardClass31);
    }

    @Test
    public void test2310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2310");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2311");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2312");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2313");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap27 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry28 = null;
        evenScheduler0.prepare(strMap27, stormMetricsRegistry28);
        java.lang.Class<?> wildcardClass30 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass30);
    }

    @Test
    public void test2314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2314");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2315");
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
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2316");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2317() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2317");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
    }

    @Test
    public void test2318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2318");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2319");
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
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2320");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2321");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2322");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2323");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2324");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
    }

    @Test
    public void test2325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2325");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2326");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2327");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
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
    public void test2328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2328");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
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
    public void test2329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2329");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2330");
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
    public void test2331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2331");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2332");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
    }

    @Test
    public void test2333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2333");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2334");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap24 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry25 = null;
        evenScheduler0.prepare(strMap24, stormMetricsRegistry25);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2335");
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
        evenScheduler0.nodeAssignmentSent("", true);
    }

    @Test
    public void test2336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2336");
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
        java.util.List<org.apache.storm.scheduler.WorkerSlot> workerSlotList29 = org.apache.storm.scheduler.EvenScheduler.sortSlots(workerSlotList28);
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
    }

    @Test
    public void test2337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2337");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap30 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap29);
        org.junit.Assert.assertNotNull(strMap30);
    }

    @Test
    public void test2338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2338");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap25 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry26 = null;
        evenScheduler0.prepare(strMap25, stormMetricsRegistry26);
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
    public void test2339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2339");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass14 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass14);
    }

    @Test
    public void test2340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2340");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2341");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2342");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2343");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2344");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2345");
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
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2346() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2346");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2347");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2348() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2348");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2349() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2349");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2350() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2350");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2351() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2351");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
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
    public void test2352() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2352");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2353() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2353");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2354() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2354");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2355() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2355");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2356() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2356");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2357() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2357");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2358() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2358");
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
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2359() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2359");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2360() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2360");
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
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test2361() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2361");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2362() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2362");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass17 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2363() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2363");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2364() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2364");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2365() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2365");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2366() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2366");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2367() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2367");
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
    public void test2368() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2368");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2369() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2369");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2370() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2370");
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
        evenScheduler0.nodeAssignmentSent("", false);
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
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2371() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2371");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2372() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2372");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2373() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2373");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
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
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2374() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2374");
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
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2375() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2375");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2376() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2376");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2377() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2377");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2378() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2378");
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
        evenScheduler0.nodeAssignmentSent("", false);
    }

    @Test
    public void test2379() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2379");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2380() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2380");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap17 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry18 = null;
        evenScheduler0.prepare(strMap17, stormMetricsRegistry18);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2381() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2381");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2382() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2382");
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
        org.apache.storm.scheduler.Topologies topologies40 = null;
        org.apache.storm.scheduler.Cluster cluster41 = null;
        // The following exception was thrown during execution in test generation
        try {
            evenScheduler0.schedule(topologies40, cluster41);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.scheduler.Cluster.needsSchedulingTopologies()\" because \"cluster\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(strMap26);
        org.junit.Assert.assertNotNull(strMap33);
    }

    @Test
    public void test2383() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2383");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap20 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2384() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2384");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2385() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2385");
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
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2386() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2386");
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
        java.lang.Class<?> wildcardClass12 = strMap11.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2387() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2387");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test2388() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2388");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2389() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2389");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2390() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2390");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass12 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass12);
    }

    @Test
    public void test2391() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2391");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2392() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2392");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap13 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry14 = null;
        evenScheduler0.prepare(strMap13, stormMetricsRegistry14);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2393() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2393");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry30 = null;
        evenScheduler0.prepare(strMap29, stormMetricsRegistry30);
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(strMap28);
    }

    @Test
    public void test2394() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2394");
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
        java.lang.Class<?> wildcardClass20 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(wildcardClass20);
    }

    @Test
    public void test2395() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2395");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap26 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry27 = null;
        evenScheduler0.prepare(strMap26, stormMetricsRegistry27);
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry30 = null;
        evenScheduler0.prepare(strMap29, stormMetricsRegistry30);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2396() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2396");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2397() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2397");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap12 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry13 = null;
        evenScheduler0.prepare(strMap12, stormMetricsRegistry13);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2398() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2398");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap3 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry4 = null;
        evenScheduler0.prepare(strMap3, stormMetricsRegistry4);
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
    }

    @Test
    public void test2399() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2399");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap20);
    }

    @Test
    public void test2400() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2400");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test2401() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2401");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
    }

    @Test
    public void test2402() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2402");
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
    }

    @Test
    public void test2403() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2403");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass26 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass26);
    }

    @Test
    public void test2404() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2404");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2405() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2405");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap16 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry17 = null;
        evenScheduler0.prepare(strMap16, stormMetricsRegistry17);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2406() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2406");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2407() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2407");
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
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2408() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2408");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap11 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass13 = strMap12.getClass();
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2409() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2409");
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
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2410() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2410");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2411() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2411");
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
    public void test2412() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2412");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
    }

    @Test
    public void test2413() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2413");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap26 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap26);
    }

    @Test
    public void test2414() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2414");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2415() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2415");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2416() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2416");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.lang.Class<?> wildcardClass22 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }

    @Test
    public void test2417() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2417");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap15 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
    }

    @Test
    public void test2418() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2418");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2419() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2419");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap18 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry19 = null;
        evenScheduler0.prepare(strMap18, stormMetricsRegistry19);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap22 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry23 = null;
        evenScheduler0.prepare(strMap22, stormMetricsRegistry23);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap21);
    }

    @Test
    public void test2420() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2420");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap14 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2421() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2421");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2422() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2422");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2423() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2423");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2424() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2424");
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
    }

    @Test
    public void test2425() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2425");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass10 = strMap9.getClass();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(wildcardClass10);
    }

    @Test
    public void test2426() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2426");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap3 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap4 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap3);
        org.junit.Assert.assertNotNull(strMap4);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2427() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2427");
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
        java.lang.Class<?> wildcardClass18 = strMap17.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2428() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2428");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass23 = strMap22.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2429() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2429");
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
        java.lang.Class<?> wildcardClass19 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap18);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2430() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2430");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2431() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2431");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap14);
    }

    @Test
    public void test2432() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2432");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
    }

    @Test
    public void test2433() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2433");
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
        java.lang.Class<?> wildcardClass21 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2434() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2434");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap27);
    }

    @Test
    public void test2435() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2435");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap25 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap25);
    }

    @Test
    public void test2436() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2436");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2437() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2437");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap6 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap6);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2438() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2438");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("", true);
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
        org.junit.Assert.assertNotNull(strMap11);
    }

    @Test
    public void test2439() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2439");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap11 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry12 = null;
        evenScheduler0.prepare(strMap11, stormMetricsRegistry12);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap9);
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2440() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2440");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap27 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap31 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap32 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap27);
        org.junit.Assert.assertNotNull(strMap31);
        org.junit.Assert.assertNotNull(strMap32);
    }

    @Test
    public void test2441() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2441");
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
    public void test2442() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2442");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap20);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2443() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2443");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass11 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2444() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2444");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test2445() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2445");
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
    public void test2446() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2446");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap28 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry29 = null;
        evenScheduler0.prepare(strMap28, stormMetricsRegistry29);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap31 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap31);
    }

    @Test
    public void test2447() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2447");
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
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
    }

    @Test
    public void test2448() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2448");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap10 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap10);
    }

    @Test
    public void test2449() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2449");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2450() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2450");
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
        evenScheduler0.cleanup();
        java.lang.Class<?> wildcardClass30 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(strMap24);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(wildcardClass30);
    }

    @Test
    public void test2451() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2451");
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
    public void test2452() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2452");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.lang.Object> strMap2 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry3 = null;
        evenScheduler0.prepare(strMap2, stormMetricsRegistry3);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap5 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.lang.Class<?> wildcardClass15 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2453() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2453");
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
    }

    @Test
    public void test2454() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2454");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2455() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2455");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2456() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2456");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
    }

    @Test
    public void test2457() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2457");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2458() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2458");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap16 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2459() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2459");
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
        java.lang.Class<?> wildcardClass18 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(wildcardClass18);
    }

    @Test
    public void test2460() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2460");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2461() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2461");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2462() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2462");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap29 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry30 = null;
        evenScheduler0.prepare(strMap29, stormMetricsRegistry30);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2463() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2463");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2464() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2464");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
    }

    @Test
    public void test2465() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2465");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2466() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2466");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap20 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry21 = null;
        evenScheduler0.prepare(strMap20, stormMetricsRegistry21);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2467() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2467");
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
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap23 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2468() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2468");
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
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap5);
    }

    @Test
    public void test2469() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2469");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap7 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2470() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2470");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.nodeAssignmentSent("", false);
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
    public void test2471() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2471");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2472() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2472");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2473() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2473");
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
    }

    @Test
    public void test2474() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2474");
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
        org.junit.Assert.assertNotNull(strMap14);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2475() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2475");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap15 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry16 = null;
        evenScheduler0.prepare(strMap15, stormMetricsRegistry16);
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2476() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2476");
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
    public void test2477() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2477");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2478() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2478");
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
        evenScheduler0.nodeAssignmentSent("", false);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2479() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2479");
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
        evenScheduler0.nodeAssignmentSent("", false);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap24 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap24);
    }

    @Test
    public void test2480() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2480");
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
    }

    @Test
    public void test2481() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2481");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        evenScheduler0.nodeAssignmentSent("", true);
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap1);
    }

    @Test
    public void test2482() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2482");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap1 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap6 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry7 = null;
        evenScheduler0.prepare(strMap6, stormMetricsRegistry7);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap9 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("", true);
        org.junit.Assert.assertNotNull(strMap1);
        org.junit.Assert.assertNotNull(strMap9);
    }

    @Test
    public void test2483() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2483");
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
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap18 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap18);
    }

    @Test
    public void test2484() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2484");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap19 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry20 = null;
        evenScheduler0.prepare(strMap19, stormMetricsRegistry20);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap22 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap22);
    }

    @Test
    public void test2485() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2485");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        java.util.Map<java.lang.String, java.lang.Object> strMap1 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry2 = null;
        evenScheduler0.prepare(strMap1, stormMetricsRegistry2);
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.lang.Object> strMap7 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry8 = null;
        evenScheduler0.prepare(strMap7, stormMetricsRegistry8);
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.lang.Class<?> wildcardClass13 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2486() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2486");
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
        java.lang.Class<?> wildcardClass29 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap11);
        org.junit.Assert.assertNotNull(strMap28);
        org.junit.Assert.assertNotNull(wildcardClass29);
    }

    @Test
    public void test2487() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2487");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap21 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry22 = null;
        evenScheduler0.prepare(strMap21, stormMetricsRegistry22);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2488() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2488");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        evenScheduler0.cleanup();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.cleanup();
        evenScheduler0.cleanup();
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
        org.junit.Assert.assertNotNull(strMap8);
    }

    @Test
    public void test2489() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2489");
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
        evenScheduler0.nodeAssignmentSent("", false);
        evenScheduler0.nodeAssignmentSent("hi!", false);
        org.junit.Assert.assertNotNull(strMap7);
    }

    @Test
    public void test2490() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2490");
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
        java.lang.Class<?> wildcardClass27 = evenScheduler0.getClass();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap23);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test2491() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2491");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap17 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap13);
        org.junit.Assert.assertNotNull(strMap17);
    }

    @Test
    public void test2492() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2492");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
        evenScheduler0.nodeAssignmentSent("hi!", false);
        java.util.Map<java.lang.String, java.lang.Object> strMap4 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry5 = null;
        evenScheduler0.prepare(strMap4, stormMetricsRegistry5);
        evenScheduler0.cleanup();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap8 = evenScheduler0.config();
        evenScheduler0.nodeAssignmentSent("hi!", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap12 = evenScheduler0.config();
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap13 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap13);
    }

    @Test
    public void test2493() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2493");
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
        java.util.Map<java.lang.String, java.lang.Object> strMap23 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry24 = null;
        evenScheduler0.prepare(strMap23, stormMetricsRegistry24);
        org.junit.Assert.assertNotNull(strMap7);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2494() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2494");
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2495() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2495");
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
        evenScheduler0.cleanup();
    }

    @Test
    public void test2496() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2496");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.nodeAssignmentSent("hi!", true);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
        org.junit.Assert.assertNotNull(strMap22);
        org.junit.Assert.assertNotNull(strMap23);
    }

    @Test
    public void test2497() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2497");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        java.util.Map<java.lang.String, java.lang.Object> strMap31 = null;
        org.apache.storm.metric.StormMetricsRegistry stormMetricsRegistry32 = null;
        evenScheduler0.prepare(strMap31, stormMetricsRegistry32);
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
    }

    @Test
    public void test2498() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2498");
        org.apache.storm.scheduler.EvenScheduler evenScheduler0 = new org.apache.storm.scheduler.EvenScheduler();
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
        evenScheduler0.cleanup();
        org.junit.Assert.assertNotNull(strMap8);
        org.junit.Assert.assertNotNull(strMap12);
        org.junit.Assert.assertNotNull(strMap16);
    }

    @Test
    public void test2499() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2499");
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
        evenScheduler0.nodeAssignmentSent("", true);
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap19 = evenScheduler0.config();
        org.junit.Assert.assertNotNull(strMap15);
        org.junit.Assert.assertNotNull(strMap19);
    }

    @Test
    public void test2500() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2500");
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
        java.util.Map<java.lang.String, java.util.Map<java.lang.String, java.lang.Double>> strMap21 = evenScheduler0.config();
        java.lang.Class<?> wildcardClass22 = strMap21.getClass();
        org.junit.Assert.assertNotNull(strMap17);
        org.junit.Assert.assertNotNull(strMap21);
        org.junit.Assert.assertNotNull(wildcardClass22);
    }
}


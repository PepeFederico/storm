package org.apache.storm.utils.staticmocking.randoop.c4;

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
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass25 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test2002() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2002");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval(1);
        monitor0.setStream("");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2003() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2003");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor9 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor9.setInterval((int) (short) -1);
        monitor9.setInterval((int) 'a');
        monitor9.setStream("");
        monitor9.setWatch("hi!");
        monitor9.setInterval((int) (short) 0);
        monitor9.setComponent("");
        monitor9.setStream("");
        monitor9.setInterval((int) '4');
        monitor9.setStream("");
        monitor9.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setInterval((int) (short) -1);
        monitor30.setInterval((int) 'a');
        monitor30.setStream("");
        monitor30.setWatch("hi!");
        monitor30.setInterval((int) (short) 0);
        monitor30.setComponent("");
        monitor30.setStream("");
        monitor30.setInterval((int) '4');
        monitor30.setStream("");
        monitor30.setWatch("hi!");
        monitor30.setComponent("");
        monitor30.setStream("hi!");
        monitor30.setTopology("hi!");
        monitor30.setWatch("");
        org.apache.storm.utils.Monitor monitor59 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor59.setTopology("hi!");
        monitor59.setComponent("");
        org.apache.storm.utils.Monitor monitor64 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor64.setTopology("");
        monitor64.setComponent("hi!");
        monitor64.setStream("");
        monitor64.setComponent("");
        monitor64.setTopology("");
        monitor64.setStream("");
        monitor64.setWatch("hi!");
        monitor64.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface81 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor64.metrics(iface81);
        monitor59.metrics(iface81);
        monitor30.metrics(iface81);
        monitor9.metrics(iface81);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface81);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor9);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(monitor59);
        org.junit.Assert.assertNotNull(monitor64);
        org.junit.Assert.assertNotNull(iface81);
    }

    @Test
    public void test2004() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2004");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setWatch("");
    }

    @Test
    public void test2005() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2005");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2006() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2006");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 10);
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setInterval((int) (short) 0);
        monitor15.setComponent("");
        monitor15.setStream("");
        monitor15.setInterval((int) '4');
        monitor15.setStream("");
        monitor15.setComponent("");
        monitor15.setWatch("");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setInterval((int) (short) 0);
        monitor38.setComponent("");
        monitor38.setStream("");
        monitor38.setInterval((int) '4');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setComponent("");
        monitor38.setStream("hi!");
        monitor38.setTopology("hi!");
        monitor38.setStream("hi!");
        org.apache.storm.utils.Monitor monitor67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor67.setInterval((int) (short) -1);
        monitor67.setInterval((int) 'a');
        monitor67.setInterval((int) ' ');
        monitor67.setComponent("");
        monitor67.setTopology("hi!");
        monitor67.setInterval(10);
        org.apache.storm.utils.Monitor monitor80 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor80.setInterval((int) (short) -1);
        monitor80.setInterval((int) 'a');
        monitor80.setInterval((int) ' ');
        monitor80.setComponent("");
        monitor80.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface91 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor80.metrics(iface91);
        monitor67.metrics(iface91);
        monitor38.metrics(iface91);
        monitor15.metrics(iface91);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface91);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor67);
        org.junit.Assert.assertNotNull(monitor80);
        org.junit.Assert.assertNotNull(iface91);
    }

    @Test
    public void test2007() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2007");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2008() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2008");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2009() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2009");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2010() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2010");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setTopology("");
        monitor15.setInterval((int) '4');
        monitor15.setTopology("hi!");
        monitor15.setStream("");
        monitor15.setComponent("");
        monitor15.setInterval((int) (short) 0);
        monitor15.setInterval((int) (byte) 100);
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setStream("");
        monitor34.setTopology("");
        monitor34.setTopology("hi!");
        monitor34.setInterval(100);
        monitor34.setStream("");
        monitor34.setComponent("");
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setTopology("hi!");
        monitor47.setComponent("");
        monitor47.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor54 = new org.apache.storm.utils.Monitor();
        monitor54.setStream("hi!");
        monitor54.setTopology("hi!");
        monitor54.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor54.metrics(iface61);
        monitor47.metrics(iface61);
        monitor34.metrics(iface61);
        monitor15.metrics(iface61);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface61);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(iface61);
    }

    @Test
    public void test2011() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2011");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
    }

    @Test
    public void test2012() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2012");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2013() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2013");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2014() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2014");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval(10);
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2015() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2015");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2016() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2016");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2017() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2017");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2018() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2018");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor5 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor5.setStream("");
        monitor5.setTopology("");
        monitor5.setTopology("hi!");
        monitor5.setTopology("");
        monitor5.setComponent("");
        monitor5.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor18.setStream("");
        monitor18.setTopology("");
        monitor18.setTopology("hi!");
        monitor18.setInterval(100);
        monitor18.setStream("");
        monitor18.setComponent("");
        org.apache.storm.utils.Monitor monitor31 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor31.setTopology("hi!");
        monitor31.setComponent("");
        monitor31.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor38 = new org.apache.storm.utils.Monitor();
        monitor38.setStream("hi!");
        monitor38.setTopology("hi!");
        monitor38.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor38.metrics(iface45);
        monitor31.metrics(iface45);
        monitor18.metrics(iface45);
        monitor5.metrics(iface45);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface45);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor5);
        org.junit.Assert.assertNotNull(monitor18);
        org.junit.Assert.assertNotNull(monitor31);
        org.junit.Assert.assertNotNull(iface45);
    }

    @Test
    public void test2019() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2019");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setWatch("");
        monitor13.setTopology("hi!");
        monitor13.setComponent("");
        monitor13.setWatch("");
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setTopology("");
        monitor30.setComponent("hi!");
        monitor30.setStream("");
        monitor30.setComponent("");
        monitor30.setTopology("");
        monitor30.setStream("");
        monitor30.setWatch("hi!");
        monitor30.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor30.metrics(iface47);
        monitor13.metrics(iface47);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface47);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(iface47);
    }

    @Test
    public void test2020() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2020");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setInterval((int) (byte) 0);
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor19 = new org.apache.storm.utils.Monitor();
        monitor19.setStream("hi!");
        monitor19.setTopology("hi!");
        monitor19.setStream("hi!");
        monitor19.setStream("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setStream("");
        monitor28.setWatch("hi!");
        monitor28.setInterval((int) (short) 0);
        monitor28.setComponent("");
        monitor28.setStream("");
        monitor28.setInterval((int) '4');
        monitor28.setStream("");
        monitor28.setWatch("hi!");
        monitor28.setComponent("");
        monitor28.setStream("hi!");
        monitor28.setTopology("hi!");
        monitor28.setStream("hi!");
        org.apache.storm.utils.Monitor monitor57 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor57.setInterval((int) (short) -1);
        monitor57.setInterval((int) 'a');
        monitor57.setInterval((int) ' ');
        monitor57.setComponent("");
        monitor57.setTopology("hi!");
        monitor57.setInterval(10);
        org.apache.storm.utils.Monitor monitor70 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor70.setInterval((int) (short) -1);
        monitor70.setInterval((int) 'a');
        monitor70.setInterval((int) ' ');
        monitor70.setComponent("");
        monitor70.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface81 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor70.metrics(iface81);
        monitor57.metrics(iface81);
        monitor28.metrics(iface81);
        monitor19.metrics(iface81);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface81);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(monitor57);
        org.junit.Assert.assertNotNull(monitor70);
        org.junit.Assert.assertNotNull(iface81);
    }

    @Test
    public void test2021() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2021");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2022() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2022");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setInterval(10);
        org.apache.storm.utils.Monitor monitor17 = new org.apache.storm.utils.Monitor();
        monitor17.setComponent("hi!");
        monitor17.setInterval((int) (byte) 10);
        monitor17.setInterval(100);
        monitor17.setWatch("hi!");
        monitor17.setComponent("");
        monitor17.setTopology("hi!");
        monitor17.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setTopology("hi!");
        monitor32.setComponent("");
        monitor32.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor39.setTopology("hi!");
        monitor39.setComponent("");
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setTopology("");
        monitor44.setComponent("hi!");
        monitor44.setStream("");
        monitor44.setComponent("");
        monitor44.setTopology("");
        monitor44.setStream("");
        monitor44.setWatch("hi!");
        monitor44.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor44.metrics(iface61);
        monitor39.metrics(iface61);
        monitor32.metrics(iface61);
        monitor17.metrics(iface61);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface61);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(iface7);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor39);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(iface61);
    }

    @Test
    public void test2023() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2023");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2024() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2024");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval(0);
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2025() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2025");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2026() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2026");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2027() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2027");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2028() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2028");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("");
    }

    @Test
    public void test2029() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2029");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2030() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2030");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2031() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2031");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2032() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2032");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2033() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2033");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("hi!");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2034() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2034");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        monitor0.setInterval(0);
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2035() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2035");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2036() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2036");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2037() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2037");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("");
        monitor0.setInterval((int) (short) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2038() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2038");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2039() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2039");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setTopology("hi!");
        monitor17.setComponent("");
        monitor17.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor24.setTopology("hi!");
        monitor24.setComponent("");
        org.apache.storm.utils.Monitor monitor29 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor29.setTopology("");
        monitor29.setComponent("hi!");
        monitor29.setStream("");
        monitor29.setComponent("");
        monitor29.setTopology("");
        monitor29.setStream("");
        monitor29.setWatch("hi!");
        monitor29.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface46 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor29.metrics(iface46);
        monitor24.metrics(iface46);
        monitor17.metrics(iface46);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface46);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor29);
        org.junit.Assert.assertNotNull(iface46);
    }

    @Test
    public void test2040() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2040");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2041() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2041");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(10);
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2042() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2042");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((int) 'a');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2043() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2043");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2044() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2044");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setInterval((int) '4');
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2045() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2045");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2046() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2046");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setStream("");
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setComponent("");
        monitor13.setComponent("");
        monitor13.setStream("hi!");
        monitor13.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor13.metrics(iface28);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface28);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(iface28);
    }

    @Test
    public void test2047() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2047");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setInterval(0);
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2048() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2048");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2049() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2049");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '#');
        monitor0.setInterval((int) '4');
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2050() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2050");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2051() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2051");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2052() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2052");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 100);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2053() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2053");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor25 = new org.apache.storm.utils.Monitor();
        monitor25.setStream("hi!");
        monitor25.setTopology("hi!");
        monitor25.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor25.metrics(iface32);
        monitor25.setComponent("");
        org.apache.storm.utils.Monitor monitor36 = new org.apache.storm.utils.Monitor();
        monitor36.setStream("hi!");
        monitor36.setTopology("hi!");
        monitor36.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor36.metrics(iface43);
        monitor25.metrics(iface43);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface43);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface32);
        org.junit.Assert.assertNotNull(iface43);
    }

    @Test
    public void test2054() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2054");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor0.metrics(iface19);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface19);
    }

    @Test
    public void test2055() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2055");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
    }

    @Test
    public void test2056() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2056");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2057() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2057");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setInterval((int) ' ');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setComponent("");
        monitor17.setStream("hi!");
        org.apache.storm.utils.Monitor monitor32 = new org.apache.storm.utils.Monitor();
        monitor32.setStream("hi!");
        monitor32.setTopology("hi!");
        monitor32.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor32.metrics(iface39);
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor43 = new org.apache.storm.utils.Monitor();
        monitor43.setStream("hi!");
        monitor43.setTopology("hi!");
        monitor43.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor43.metrics(iface50);
        monitor32.metrics(iface50);
        monitor17.metrics(iface50);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface50);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(iface39);
        org.junit.Assert.assertNotNull(iface50);
    }

    @Test
    public void test2058() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2058");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2059() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2059");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (short) 0);
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2060() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2060");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setStream("");
        monitor13.setWatch("hi!");
        monitor13.setInterval((int) (short) 0);
        monitor13.setComponent("");
        monitor13.setStream("");
        monitor13.setInterval((int) '4');
        monitor13.setStream("");
        monitor13.setWatch("hi!");
        monitor13.setComponent("");
        monitor13.setStream("hi!");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setInterval((int) ' ');
        monitor38.setComponent("");
        monitor38.setTopology("hi!");
        monitor38.setComponent("hi!");
        monitor38.setComponent("");
        monitor38.setStream("");
        monitor38.setComponent("");
        monitor38.setWatch("");
        org.apache.storm.utils.Monitor monitor59 = new org.apache.storm.utils.Monitor();
        monitor59.setStream("hi!");
        monitor59.setTopology("hi!");
        monitor59.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface66 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor59.metrics(iface66);
        monitor59.setComponent("");
        org.apache.storm.utils.Monitor monitor70 = new org.apache.storm.utils.Monitor();
        monitor70.setStream("hi!");
        monitor70.setTopology("hi!");
        monitor70.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface77 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor70.metrics(iface77);
        monitor59.metrics(iface77);
        monitor38.metrics(iface77);
        monitor13.metrics(iface77);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface77);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(iface66);
        org.junit.Assert.assertNotNull(iface77);
    }

    @Test
    public void test2061() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2061");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2062() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2062");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2063() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2063");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2064() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2064");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2065() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2065");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2066() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2066");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2067() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2067");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2068() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2068");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2069() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2069");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2070() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2070");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2071() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2071");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2072() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2072");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2073() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2073");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2074() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2074");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) ' ');
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor23.setTopology("");
        monitor23.setComponent("hi!");
        monitor23.setStream("");
        monitor23.setComponent("");
        monitor23.setTopology("");
        monitor23.setStream("");
        monitor23.setWatch("hi!");
        monitor23.setTopology("hi!");
        monitor23.setComponent("");
        org.apache.storm.utils.Monitor monitor42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor42.setInterval((int) (short) -1);
        monitor42.setInterval((int) 'a');
        monitor42.setInterval((int) ' ');
        monitor42.setStream("");
        monitor42.setWatch("hi!");
        monitor42.setComponent("");
        monitor42.setWatch("");
        org.apache.storm.utils.Monitor monitor57 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor57.setInterval((int) (short) -1);
        monitor57.setInterval((int) 'a');
        monitor57.setStream("");
        monitor57.setWatch("");
        monitor57.setInterval((int) (byte) 1);
        monitor57.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface70 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor57.metrics(iface70);
        monitor42.metrics(iface70);
        monitor23.metrics(iface70);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface70);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor23);
        org.junit.Assert.assertNotNull(monitor42);
        org.junit.Assert.assertNotNull(monitor57);
        org.junit.Assert.assertNotNull(iface70);
    }

    @Test
    public void test2075() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2075");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2076() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2076");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(1);
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setInterval((int) ' ');
        monitor11.setComponent("");
        monitor11.setTopology("hi!");
        monitor11.setInterval(10);
        org.apache.storm.utils.Monitor monitor24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor24.setInterval((int) (short) -1);
        monitor24.setInterval((int) 'a');
        monitor24.setInterval((int) ' ');
        monitor24.setComponent("");
        monitor24.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface35 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor24.metrics(iface35);
        monitor11.metrics(iface35);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface35);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(iface35);
    }

    @Test
    public void test2077() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2077");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2078() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2078");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2079() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2079");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) (short) 0);
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2080() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2080");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2081() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2081");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setComponent("hi!");
        monitor15.setInterval((int) (byte) 10);
        monitor15.setInterval(100);
        monitor15.setWatch("hi!");
        monitor15.setComponent("");
        monitor15.setTopology("hi!");
        monitor15.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setTopology("hi!");
        monitor30.setComponent("");
        monitor30.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor37.setTopology("hi!");
        monitor37.setComponent("");
        org.apache.storm.utils.Monitor monitor42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor42.setTopology("");
        monitor42.setComponent("hi!");
        monitor42.setStream("");
        monitor42.setComponent("");
        monitor42.setTopology("");
        monitor42.setStream("");
        monitor42.setWatch("hi!");
        monitor42.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface59 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor42.metrics(iface59);
        monitor37.metrics(iface59);
        monitor30.metrics(iface59);
        monitor15.metrics(iface59);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface59);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(monitor37);
        org.junit.Assert.assertNotNull(monitor42);
        org.junit.Assert.assertNotNull(iface59);
    }

    @Test
    public void test2082() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2082");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2083() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2083");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2084() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2084");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2085() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2085");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2086() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2086");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor0.metrics(iface13);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface13);
    }

    @Test
    public void test2087() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2087");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2088() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2088");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
    }

    @Test
    public void test2089() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2089");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor9 = new org.apache.storm.utils.Monitor();
        monitor9.setComponent("hi!");
        monitor9.setInterval((int) (byte) 10);
        monitor9.setInterval(100);
        monitor9.setWatch("hi!");
        monitor9.setComponent("");
        monitor9.setTopology("hi!");
        monitor9.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor24.setTopology("hi!");
        monitor24.setComponent("");
        monitor24.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor31 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor31.setTopology("hi!");
        monitor31.setComponent("");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setTopology("");
        monitor36.setComponent("hi!");
        monitor36.setStream("");
        monitor36.setComponent("");
        monitor36.setTopology("");
        monitor36.setStream("");
        monitor36.setWatch("hi!");
        monitor36.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor36.metrics(iface53);
        monitor31.metrics(iface53);
        monitor24.metrics(iface53);
        monitor9.metrics(iface53);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface53);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor31);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface53);
    }

    @Test
    public void test2090() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2090");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2091() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2091");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2092() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2092");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2093() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2093");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2094() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2094");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2095() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2095");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setInterval((int) '#');
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2096() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2096");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2097() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2097");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2098() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2098");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
    }

    @Test
    public void test2099() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2099");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor15.metrics(iface22);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = new org.apache.storm.utils.Monitor();
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor26.metrics(iface33);
        monitor15.metrics(iface33);
        monitor0.metrics(iface33);
        org.apache.storm.utils.Monitor monitor37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor37.setInterval((int) (short) -1);
        monitor37.setInterval((int) 'a');
        monitor37.setInterval((int) ' ');
        monitor37.setComponent("");
        monitor37.setTopology("hi!");
        monitor37.setInterval(10);
        org.apache.storm.utils.Monitor monitor50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor50.setInterval((int) (short) -1);
        monitor50.setInterval((int) 'a');
        monitor50.setInterval((int) ' ');
        monitor50.setComponent("");
        monitor50.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor50.metrics(iface61);
        monitor37.metrics(iface61);
        monitor0.metrics(iface61);
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface67 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface67);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.generated.Nimbus$Iface.getTopologyInfoByNameWithOpts(String, org.apache.storm.generated.GetInfoOptions)\" because \"client\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(iface33);
        org.junit.Assert.assertNotNull(monitor37);
        org.junit.Assert.assertNotNull(monitor50);
        org.junit.Assert.assertNotNull(iface61);
    }

    @Test
    public void test2100() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2100");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2101() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2101");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2102() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2102");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2103() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2103");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setWatch("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setInterval((int) (short) -1);
        monitor34.setInterval((int) 'a');
        monitor34.setStream("");
        monitor34.setWatch("");
        monitor34.setInterval((int) (byte) 1);
        monitor34.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor34.metrics(iface47);
        monitor19.metrics(iface47);
        monitor0.metrics(iface47);
        java.lang.Class<?> wildcardClass51 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(wildcardClass51);
    }

    @Test
    public void test2104() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2104");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2105() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2105");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setInterval((int) '4');
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2106() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2106");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2107() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2107");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2108() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2108");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2109() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2109");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("");
        monitor0.setInterval((int) ' ');
        java.lang.Class<?> wildcardClass25 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test2110() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2110");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setInterval((int) (short) 0);
        monitor15.setComponent("");
        monitor15.setStream("");
        monitor15.setInterval((int) '4');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setStream("");
        monitor36.setWatch("hi!");
        monitor36.setInterval((int) (short) 0);
        monitor36.setComponent("");
        monitor36.setStream("");
        monitor36.setInterval((int) '4');
        monitor36.setStream("");
        monitor36.setWatch("hi!");
        monitor36.setComponent("");
        monitor36.setStream("hi!");
        monitor36.setTopology("hi!");
        monitor36.setWatch("");
        org.apache.storm.utils.Monitor monitor65 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor65.setTopology("hi!");
        monitor65.setComponent("");
        org.apache.storm.utils.Monitor monitor70 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor70.setTopology("");
        monitor70.setComponent("hi!");
        monitor70.setStream("");
        monitor70.setComponent("");
        monitor70.setTopology("");
        monitor70.setStream("");
        monitor70.setWatch("hi!");
        monitor70.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface87 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor70.metrics(iface87);
        monitor65.metrics(iface87);
        monitor36.metrics(iface87);
        monitor15.metrics(iface87);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface87);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(monitor65);
        org.junit.Assert.assertNotNull(monitor70);
        org.junit.Assert.assertNotNull(iface87);
    }

    @Test
    public void test2111() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2111");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setStream("");
        monitor21.setTopology("");
        monitor21.setTopology("hi!");
        monitor21.setTopology("");
        monitor21.setStream("");
        monitor21.setComponent("hi!");
        monitor21.setWatch("");
        monitor21.setWatch("");
        monitor21.setStream("");
        monitor21.setInterval(10);
        monitor21.setComponent("");
        monitor21.setInterval((int) 'a');
        monitor21.setWatch("hi!");
        monitor21.setTopology("hi!");
        monitor21.setComponent("");
        org.apache.storm.utils.Monitor monitor52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor52.setInterval((int) (short) -1);
        monitor52.setInterval((int) 'a');
        monitor52.setStream("");
        monitor52.setWatch("");
        monitor52.setInterval((int) (byte) 1);
        monitor52.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface65 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor52.metrics(iface65);
        monitor21.metrics(iface65);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface65);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(monitor52);
        org.junit.Assert.assertNotNull(iface65);
    }

    @Test
    public void test2112() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2112");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setStream("");
        monitor19.setWatch("");
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("");
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setInterval((int) ' ');
        monitor36.setComponent("");
        monitor36.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor36.metrics(iface47);
        monitor19.metrics(iface47);
        monitor0.metrics(iface47);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface47);
    }

    @Test
    public void test2113() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2113");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setWatch("");
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setComponent("hi!");
        monitor15.setWatch("hi!");
        monitor15.setComponent("");
        monitor15.setInterval((int) ' ');
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setInterval((int) (byte) 1);
        monitor32.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor32.metrics(iface45);
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setInterval((int) (short) -1);
        monitor47.setInterval((int) 'a');
        monitor47.setInterval((int) ' ');
        monitor47.setComponent("");
        monitor47.setTopology("hi!");
        monitor47.setComponent("hi!");
        monitor47.setComponent("");
        monitor47.setStream("");
        monitor47.setComponent("");
        monitor47.setWatch("");
        org.apache.storm.utils.Monitor monitor68 = new org.apache.storm.utils.Monitor();
        monitor68.setStream("hi!");
        monitor68.setTopology("hi!");
        monitor68.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface75 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor68.metrics(iface75);
        monitor68.setComponent("");
        org.apache.storm.utils.Monitor monitor79 = new org.apache.storm.utils.Monitor();
        monitor79.setStream("hi!");
        monitor79.setTopology("hi!");
        monitor79.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface86 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor79.metrics(iface86);
        monitor68.metrics(iface86);
        monitor47.metrics(iface86);
        monitor32.metrics(iface86);
        monitor15.metrics(iface86);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface86);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface45);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(iface75);
        org.junit.Assert.assertNotNull(iface86);
    }

    @Test
    public void test2114() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2114");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2115() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2115");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test2116() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2116");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2117() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2117");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setInterval(10);
    }

    @Test
    public void test2118() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2118");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass31 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass31);
    }

    @Test
    public void test2119() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2119");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2120() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2120");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2121() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2121");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setInterval((int) (byte) 0);
        monitor0.setInterval((int) (short) 10);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2122() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2122");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2123() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2123");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
    }

    @Test
    public void test2124() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2124");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setComponent("hi!");
        org.apache.storm.generated.Nimbus.Iface iface17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface17);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface17);
    }

    @Test
    public void test2125() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2125");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor11 = new org.apache.storm.utils.Monitor();
        monitor11.setStream("hi!");
        monitor11.setTopology("hi!");
        monitor11.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor11.metrics(iface18);
        monitor0.metrics(iface18);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(iface7);
        org.junit.Assert.assertNotNull(iface18);
    }

    @Test
    public void test2126() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2126");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
    }

    @Test
    public void test2127() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2127");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
    }

    @Test
    public void test2128() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2128");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2129() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2129");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '#');
        monitor0.setInterval((int) '4');
        monitor0.setInterval(0);
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2130() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2130");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2131() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2131");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2132() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2132");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2133() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2133");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2134() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2134");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2135() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2135");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2136() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2136");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2137() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2137");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((-1));
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2138() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2138");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setInterval((int) ' ');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2139() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2139");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2140() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2140");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2141() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2141");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2142() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2142");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2143() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2143");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setInterval((int) (short) 0);
        monitor19.setComponent("");
        monitor19.setStream("");
        monitor19.setInterval((int) '4');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setStream("hi!");
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setInterval((int) (short) -1);
        monitor44.setInterval((int) 'a');
        monitor44.setInterval((int) ' ');
        monitor44.setComponent("");
        monitor44.setTopology("hi!");
        monitor44.setComponent("hi!");
        monitor44.setComponent("");
        monitor44.setStream("");
        monitor44.setComponent("");
        monitor44.setWatch("");
        org.apache.storm.utils.Monitor monitor65 = new org.apache.storm.utils.Monitor();
        monitor65.setStream("hi!");
        monitor65.setTopology("hi!");
        monitor65.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor65.metrics(iface72);
        monitor65.setComponent("");
        org.apache.storm.utils.Monitor monitor76 = new org.apache.storm.utils.Monitor();
        monitor76.setStream("hi!");
        monitor76.setTopology("hi!");
        monitor76.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface83 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor76.metrics(iface83);
        monitor65.metrics(iface83);
        monitor44.metrics(iface83);
        monitor19.metrics(iface83);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface83);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(iface72);
        org.junit.Assert.assertNotNull(iface83);
    }

    @Test
    public void test2144() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2144");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2145() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2145");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2146() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2146");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) (byte) 0);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2147() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2147");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) 'a');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2148() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2148");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor23.setInterval((int) (short) -1);
        monitor23.setInterval((int) 'a');
        monitor23.setInterval((int) ' ');
        monitor23.setStream("");
        monitor23.setWatch("hi!");
        monitor23.setComponent("");
        monitor23.setComponent("");
        monitor23.setWatch("");
        org.apache.storm.utils.Monitor monitor40 = new org.apache.storm.utils.Monitor();
        monitor40.setStream("hi!");
        monitor40.setTopology("hi!");
        monitor40.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor40.metrics(iface47);
        monitor23.metrics(iface47);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface47);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor23);
        org.junit.Assert.assertNotNull(iface47);
    }

    @Test
    public void test2149() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2149");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2150() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2150");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2151() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2151");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2152() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2152");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2153() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2153");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2154() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2154");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor9 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor9.setInterval((int) (short) -1);
        monitor9.setInterval((int) 'a');
        monitor9.setInterval((int) ' ');
        monitor9.setStream("");
        monitor9.setWatch("hi!");
        monitor9.setComponent("");
        monitor9.setWatch("");
        monitor9.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = new org.apache.storm.utils.Monitor();
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor26.metrics(iface33);
        monitor9.metrics(iface33);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface33);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor9);
        org.junit.Assert.assertNotNull(iface33);
    }

    @Test
    public void test2155() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2155");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2156() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2156");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) 10);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor17 = new org.apache.storm.utils.Monitor();
        monitor17.setStream("hi!");
        monitor17.setTopology("hi!");
        monitor17.setStream("hi!");
        monitor17.setStream("");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setStream("");
        monitor26.setWatch("hi!");
        monitor26.setInterval((int) (short) 0);
        monitor26.setComponent("");
        monitor26.setStream("");
        monitor26.setInterval((int) '4');
        monitor26.setStream("");
        monitor26.setWatch("hi!");
        monitor26.setComponent("");
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.utils.Monitor monitor55 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor55.setInterval((int) (short) -1);
        monitor55.setInterval((int) 'a');
        monitor55.setInterval((int) ' ');
        monitor55.setComponent("");
        monitor55.setTopology("hi!");
        monitor55.setInterval(10);
        org.apache.storm.utils.Monitor monitor68 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor68.setInterval((int) (short) -1);
        monitor68.setInterval((int) 'a');
        monitor68.setInterval((int) ' ');
        monitor68.setComponent("");
        monitor68.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface79 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor68.metrics(iface79);
        monitor55.metrics(iface79);
        monitor26.metrics(iface79);
        monitor17.metrics(iface79);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface79);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(monitor55);
        org.junit.Assert.assertNotNull(monitor68);
        org.junit.Assert.assertNotNull(iface79);
    }

    @Test
    public void test2157() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2157");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2158() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2158");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2159() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2159");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor23 = new org.apache.storm.utils.Monitor();
        monitor23.setComponent("hi!");
        monitor23.setInterval((int) (byte) 10);
        monitor23.setInterval(100);
        monitor23.setWatch("hi!");
        monitor23.setComponent("");
        monitor23.setTopology("hi!");
        monitor23.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setTopology("hi!");
        monitor38.setComponent("");
        monitor38.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor45.setTopology("hi!");
        monitor45.setComponent("");
        org.apache.storm.utils.Monitor monitor50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor50.setTopology("");
        monitor50.setComponent("hi!");
        monitor50.setStream("");
        monitor50.setComponent("");
        monitor50.setTopology("");
        monitor50.setStream("");
        monitor50.setWatch("hi!");
        monitor50.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor50.metrics(iface67);
        monitor45.metrics(iface67);
        monitor38.metrics(iface67);
        monitor23.metrics(iface67);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface67);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor45);
        org.junit.Assert.assertNotNull(monitor50);
        org.junit.Assert.assertNotNull(iface67);
    }

    @Test
    public void test2160() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2160");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2161() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2161");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2162() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2162");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2163() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2163");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2164() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2164");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2165() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2165");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2166() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2166");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor17 = new org.apache.storm.utils.Monitor();
        monitor17.setComponent("hi!");
        monitor17.setInterval((int) (byte) 10);
        monitor17.setInterval(100);
        monitor17.setWatch("hi!");
        monitor17.setStream("");
        monitor17.setTopology("hi!");
        monitor17.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setInterval((int) (byte) 1);
        monitor32.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor32.metrics(iface45);
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setInterval((int) (short) -1);
        monitor47.setInterval((int) 'a');
        monitor47.setInterval((int) ' ');
        monitor47.setInterval((int) (byte) -1);
        monitor47.setInterval((int) (byte) 10);
        monitor47.setComponent("");
        org.apache.storm.utils.Monitor monitor60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor60.setInterval((int) (short) -1);
        monitor60.setInterval((int) 'a');
        monitor60.setInterval((int) ' ');
        monitor60.setStream("");
        monitor60.setWatch("hi!");
        monitor60.setComponent("");
        monitor60.setComponent("");
        monitor60.setWatch("");
        org.apache.storm.utils.Monitor monitor77 = new org.apache.storm.utils.Monitor();
        monitor77.setStream("hi!");
        monitor77.setTopology("hi!");
        monitor77.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface84 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor77.metrics(iface84);
        monitor60.metrics(iface84);
        monitor47.metrics(iface84);
        monitor32.metrics(iface84);
        monitor17.metrics(iface84);
        monitor0.metrics(iface84);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface45);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(monitor60);
        org.junit.Assert.assertNotNull(iface84);
    }

    @Test
    public void test2167() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2167");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2168() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2168");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2169() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2169");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((int) '#');
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2170() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2170");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2171() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2171");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setInterval((int) (short) 0);
        monitor19.setComponent("");
        monitor19.setStream("");
        monitor19.setInterval((int) '4');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setStream("hi!");
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setInterval((int) (short) -1);
        monitor44.setInterval((int) 'a');
        monitor44.setInterval((int) ' ');
        monitor44.setComponent("");
        monitor44.setTopology("hi!");
        monitor44.setComponent("hi!");
        monitor44.setComponent("");
        monitor44.setStream("");
        monitor44.setComponent("");
        monitor44.setWatch("");
        org.apache.storm.utils.Monitor monitor65 = new org.apache.storm.utils.Monitor();
        monitor65.setStream("hi!");
        monitor65.setTopology("hi!");
        monitor65.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor65.metrics(iface72);
        monitor65.setComponent("");
        org.apache.storm.utils.Monitor monitor76 = new org.apache.storm.utils.Monitor();
        monitor76.setStream("hi!");
        monitor76.setTopology("hi!");
        monitor76.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface83 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor76.metrics(iface83);
        monitor65.metrics(iface83);
        monitor44.metrics(iface83);
        monitor19.metrics(iface83);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface83);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(iface72);
        org.junit.Assert.assertNotNull(iface83);
    }

    @Test
    public void test2172() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2172");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2173() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2173");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2174() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2174");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2175() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2175");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2176() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2176");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2177() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2177");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2178() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2178");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2179() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2179");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2180() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2180");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2181() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2181");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setInterval((int) ' ');
        monitor17.setComponent("");
        monitor17.setTopology("");
        monitor17.setStream("");
        monitor17.setStream("hi!");
        monitor17.setWatch("hi!");
        monitor17.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor36 = new org.apache.storm.utils.Monitor();
        monitor36.setStream("hi!");
        monitor36.setTopology("hi!");
        monitor36.setStream("hi!");
        monitor36.setStream("");
        monitor36.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setInterval((int) (short) -1);
        monitor47.setInterval((int) 'a');
        monitor47.setInterval((int) ' ');
        monitor47.setStream("");
        monitor47.setWatch("hi!");
        monitor47.setComponent("");
        monitor47.setWatch("");
        org.apache.storm.utils.Monitor monitor62 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor62.setInterval((int) (short) -1);
        monitor62.setInterval((int) 'a');
        monitor62.setStream("");
        monitor62.setWatch("");
        monitor62.setInterval((int) (byte) 1);
        monitor62.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface75 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor62.metrics(iface75);
        monitor47.metrics(iface75);
        monitor47.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface80 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor47.metrics(iface80);
        monitor36.metrics(iface80);
        monitor17.metrics(iface80);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface80);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(monitor62);
        org.junit.Assert.assertNotNull(iface75);
        org.junit.Assert.assertNotNull(iface80);
    }

    @Test
    public void test2182() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2182");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setWatch("");
        monitor0.setInterval(1);
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2183() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2183");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2184() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2184");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2185() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2185");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2186() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2186");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setTopology("");
    }

    @Test
    public void test2187() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2187");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2188() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2188");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) 'a');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2189() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2189");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass27 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test2190() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2190");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
    }

    @Test
    public void test2191() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2191");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2192() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2192");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
    }

    @Test
    public void test2193() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2193");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2194() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2194");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        monitor15.setStream("");
        org.apache.storm.utils.Monitor monitor24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor24.setInterval((int) (short) -1);
        monitor24.setInterval((int) 'a');
        monitor24.setStream("");
        monitor24.setWatch("hi!");
        monitor24.setInterval((int) (short) 0);
        monitor24.setComponent("");
        monitor24.setStream("");
        monitor24.setInterval((int) '4');
        monitor24.setStream("");
        monitor24.setWatch("hi!");
        monitor24.setComponent("");
        monitor24.setStream("hi!");
        monitor24.setTopology("hi!");
        monitor24.setStream("hi!");
        org.apache.storm.utils.Monitor monitor53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor53.setInterval((int) (short) -1);
        monitor53.setInterval((int) 'a');
        monitor53.setInterval((int) ' ');
        monitor53.setComponent("");
        monitor53.setTopology("hi!");
        monitor53.setInterval(10);
        org.apache.storm.utils.Monitor monitor66 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor66.setInterval((int) (short) -1);
        monitor66.setInterval((int) 'a');
        monitor66.setInterval((int) ' ');
        monitor66.setComponent("");
        monitor66.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface77 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor66.metrics(iface77);
        monitor53.metrics(iface77);
        monitor24.metrics(iface77);
        monitor15.metrics(iface77);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface77);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(monitor66);
        org.junit.Assert.assertNotNull(iface77);
    }

    @Test
    public void test2195() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2195");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2196() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2196");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
    }

    @Test
    public void test2197() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2197");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2198() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2198");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2199() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2199");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2200() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2200");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2201() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2201");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor13 = new org.apache.storm.utils.Monitor();
        monitor13.setStream("hi!");
        monitor13.setTopology("hi!");
        monitor13.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface20 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor13.metrics(iface20);
        monitor13.setComponent("");
        org.apache.storm.utils.Monitor monitor24 = new org.apache.storm.utils.Monitor();
        monitor24.setStream("hi!");
        monitor24.setTopology("hi!");
        monitor24.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface31 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor24.metrics(iface31);
        monitor13.metrics(iface31);
        monitor0.metrics(iface31);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface20);
        org.junit.Assert.assertNotNull(iface31);
    }

    @Test
    public void test2202() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2202");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2203() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2203");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2204() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2204");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2205() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2205");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setWatch("");
        monitor19.setComponent("");
        monitor19.setComponent("");
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor40 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor40.setInterval((int) (short) -1);
        monitor40.setInterval((int) 'a');
        monitor40.setStream("");
        monitor40.setWatch("hi!");
        monitor40.setInterval(1);
        monitor40.setComponent("");
        org.apache.storm.utils.Monitor monitor53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor53.setInterval((int) (short) -1);
        monitor53.setInterval((int) 'a');
        monitor53.setInterval((int) ' ');
        monitor53.setStream("");
        monitor53.setWatch("hi!");
        monitor53.setComponent("");
        monitor53.setStream("hi!");
        org.apache.storm.utils.Monitor monitor68 = new org.apache.storm.utils.Monitor();
        monitor68.setStream("hi!");
        monitor68.setTopology("hi!");
        monitor68.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface75 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor68.metrics(iface75);
        monitor68.setComponent("");
        org.apache.storm.utils.Monitor monitor79 = new org.apache.storm.utils.Monitor();
        monitor79.setStream("hi!");
        monitor79.setTopology("hi!");
        monitor79.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface86 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor79.metrics(iface86);
        monitor68.metrics(iface86);
        monitor53.metrics(iface86);
        monitor40.metrics(iface86);
        monitor19.metrics(iface86);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface86);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor40);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(iface75);
        org.junit.Assert.assertNotNull(iface86);
    }

    @Test
    public void test2206() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2206");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setComponent("");
        monitor0.setStream("hi!");
    }

    @Test
    public void test2207() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2207");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2208() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2208");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2209() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2209");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) ' ');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2210() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2210");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
    }

    @Test
    public void test2211() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2211");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval((int) (byte) 100);
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setInterval((int) (short) 0);
        monitor17.setComponent("");
        monitor17.setStream("");
        monitor17.setInterval((int) '4');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setInterval((int) (short) 0);
        monitor38.setComponent("");
        monitor38.setStream("");
        monitor38.setInterval((int) '4');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setComponent("");
        monitor38.setStream("hi!");
        monitor38.setTopology("hi!");
        monitor38.setWatch("");
        org.apache.storm.utils.Monitor monitor67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor67.setTopology("hi!");
        monitor67.setComponent("");
        org.apache.storm.utils.Monitor monitor72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor72.setTopology("");
        monitor72.setComponent("hi!");
        monitor72.setStream("");
        monitor72.setComponent("");
        monitor72.setTopology("");
        monitor72.setStream("");
        monitor72.setWatch("hi!");
        monitor72.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface89 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor72.metrics(iface89);
        monitor67.metrics(iface89);
        monitor38.metrics(iface89);
        monitor17.metrics(iface89);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface89);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor67);
        org.junit.Assert.assertNotNull(monitor72);
        org.junit.Assert.assertNotNull(iface89);
    }

    @Test
    public void test2212() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2212");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2213() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2213");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor25 = new org.apache.storm.utils.Monitor();
        monitor25.setComponent("hi!");
        monitor25.setInterval((int) (byte) 10);
        monitor25.setInterval(100);
        monitor25.setWatch("hi!");
        monitor25.setComponent("");
        monitor25.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setInterval((int) (short) 0);
        monitor38.setComponent("");
        monitor38.setStream("hi!");
        monitor38.setInterval((int) (byte) 1);
        org.apache.storm.utils.Monitor monitor55 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor55.setInterval((int) (short) -1);
        monitor55.setInterval((int) 'a');
        monitor55.setInterval((int) ' ');
        monitor55.setComponent("");
        monitor55.setTopology("hi!");
        monitor55.setInterval(10);
        org.apache.storm.utils.Monitor monitor68 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor68.setInterval((int) (short) -1);
        monitor68.setInterval((int) 'a');
        monitor68.setInterval((int) ' ');
        monitor68.setComponent("");
        monitor68.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface79 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor68.metrics(iface79);
        monitor55.metrics(iface79);
        monitor38.metrics(iface79);
        monitor25.metrics(iface79);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface79);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor55);
        org.junit.Assert.assertNotNull(monitor68);
        org.junit.Assert.assertNotNull(iface79);
    }

    @Test
    public void test2214() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2214");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2215() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2215");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2216() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2216");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2217() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2217");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2218() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2218");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2219() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2219");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2220() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2220");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2221() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2221");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setInterval((int) (byte) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2222() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2222");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor0.metrics(iface13);
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setInterval((int) ' ');
        monitor15.setComponent("");
        monitor15.setTopology("hi!");
        monitor15.setComponent("hi!");
        monitor15.setComponent("");
        monitor15.setStream("");
        monitor15.setComponent("");
        monitor15.setWatch("");
        org.apache.storm.utils.Monitor monitor36 = new org.apache.storm.utils.Monitor();
        monitor36.setStream("hi!");
        monitor36.setTopology("hi!");
        monitor36.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor36.metrics(iface43);
        monitor36.setComponent("");
        org.apache.storm.utils.Monitor monitor47 = new org.apache.storm.utils.Monitor();
        monitor47.setStream("hi!");
        monitor47.setTopology("hi!");
        monitor47.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor47.metrics(iface54);
        monitor36.metrics(iface54);
        monitor15.metrics(iface54);
        monitor0.metrics(iface54);
        monitor0.setComponent("");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass63 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface13);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(iface43);
        org.junit.Assert.assertNotNull(iface54);
        org.junit.Assert.assertNotNull(wildcardClass63);
    }

    @Test
    public void test2223() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2223");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2224() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2224");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2225() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2225");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("hi!");
    }

    @Test
    public void test2226() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2226");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2227() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2227");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2228() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2228");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2229() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2229");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2230() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2230");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2231() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2231");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor19 = new org.apache.storm.utils.Monitor();
        monitor19.setStream("hi!");
        monitor19.setTopology("hi!");
        monitor19.setStream("hi!");
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setInterval((int) (short) -1);
        monitor30.setInterval((int) 'a');
        monitor30.setInterval((int) ' ');
        monitor30.setStream("");
        monitor30.setWatch("hi!");
        monitor30.setComponent("");
        monitor30.setWatch("");
        org.apache.storm.utils.Monitor monitor45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor45.setInterval((int) (short) -1);
        monitor45.setInterval((int) 'a');
        monitor45.setStream("");
        monitor45.setWatch("");
        monitor45.setInterval((int) (byte) 1);
        monitor45.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor45.metrics(iface58);
        monitor30.metrics(iface58);
        monitor30.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface63 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor30.metrics(iface63);
        monitor19.metrics(iface63);
        monitor0.metrics(iface63);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(monitor45);
        org.junit.Assert.assertNotNull(iface58);
        org.junit.Assert.assertNotNull(iface63);
    }

    @Test
    public void test2232() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2232");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2233() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2233");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2234() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2234");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 100);
    }

    @Test
    public void test2235() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2235");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(10);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2236() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2236");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2237() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2237");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2238() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2238");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor17 = new org.apache.storm.utils.Monitor();
        monitor17.setStream("hi!");
        monitor17.setTopology("hi!");
        monitor17.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor17.metrics(iface24);
        monitor17.setWatch("hi!");
        monitor17.setComponent("");
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setInterval((int) (short) -1);
        monitor30.setInterval((int) 'a');
        monitor30.setInterval((int) ' ');
        monitor30.setStream("");
        monitor30.setWatch("hi!");
        monitor30.setComponent("");
        monitor30.setStream("hi!");
        org.apache.storm.utils.Monitor monitor45 = new org.apache.storm.utils.Monitor();
        monitor45.setStream("hi!");
        monitor45.setTopology("hi!");
        monitor45.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor45.metrics(iface52);
        monitor45.setComponent("");
        org.apache.storm.utils.Monitor monitor56 = new org.apache.storm.utils.Monitor();
        monitor56.setStream("hi!");
        monitor56.setTopology("hi!");
        monitor56.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface63 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor56.metrics(iface63);
        monitor45.metrics(iface63);
        monitor30.metrics(iface63);
        org.apache.storm.utils.Monitor monitor67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor67.setInterval((int) (short) -1);
        monitor67.setInterval((int) 'a');
        monitor67.setInterval((int) ' ');
        monitor67.setComponent("");
        monitor67.setTopology("hi!");
        monitor67.setInterval(10);
        org.apache.storm.utils.Monitor monitor80 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor80.setInterval((int) (short) -1);
        monitor80.setInterval((int) 'a');
        monitor80.setInterval((int) ' ');
        monitor80.setComponent("");
        monitor80.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface91 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor80.metrics(iface91);
        monitor67.metrics(iface91);
        monitor30.metrics(iface91);
        monitor17.metrics(iface91);
        monitor0.metrics(iface91);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface24);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(iface52);
        org.junit.Assert.assertNotNull(iface63);
        org.junit.Assert.assertNotNull(monitor67);
        org.junit.Assert.assertNotNull(monitor80);
        org.junit.Assert.assertNotNull(iface91);
    }

    @Test
    public void test2239() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2239");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2240() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2240");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor7.setInterval((int) (short) -1);
        monitor7.setInterval((int) 'a');
        monitor7.setStream("");
        monitor7.setWatch("hi!");
        monitor7.setInterval((int) (short) 0);
        monitor7.setComponent("");
        monitor7.setStream("");
        monitor7.setInterval((int) '4');
        monitor7.setStream("");
        monitor7.setWatch("hi!");
        monitor7.setComponent("");
        monitor7.setStream("hi!");
        monitor7.setTopology("hi!");
        monitor7.setWatch("");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setTopology("hi!");
        monitor36.setComponent("");
        org.apache.storm.utils.Monitor monitor41 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor41.setTopology("");
        monitor41.setComponent("hi!");
        monitor41.setStream("");
        monitor41.setComponent("");
        monitor41.setTopology("");
        monitor41.setStream("");
        monitor41.setWatch("hi!");
        monitor41.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor41.metrics(iface58);
        monitor36.metrics(iface58);
        monitor7.metrics(iface58);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface58);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream: hi! not found");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor7);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(monitor41);
        org.junit.Assert.assertNotNull(iface58);
    }

    @Test
    public void test2241() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2241");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
    }

    @Test
    public void test2242() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2242");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor5 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor5.setInterval((int) (short) -1);
        monitor5.setInterval((int) 'a');
        monitor5.setTopology("");
        monitor5.setInterval((int) '4');
        monitor5.setTopology("hi!");
        monitor5.setTopology("hi!");
        monitor5.setWatch("hi!");
        monitor5.setWatch("hi!");
        monitor5.setComponent("");
        org.apache.storm.utils.Monitor monitor24 = new org.apache.storm.utils.Monitor();
        monitor24.setStream("hi!");
        monitor24.setTopology("hi!");
        monitor24.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface31 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor24.metrics(iface31);
        monitor5.metrics(iface31);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface31);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor5);
        org.junit.Assert.assertNotNull(iface31);
    }

    @Test
    public void test2243() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2243");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setInterval((int) (short) -1);
        monitor21.setInterval((int) 'a');
        monitor21.setInterval((int) ' ');
        monitor21.setStream("");
        monitor21.setWatch("hi!");
        monitor21.setComponent("");
        monitor21.setWatch("");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setStream("");
        monitor36.setWatch("");
        monitor36.setInterval((int) (byte) 1);
        monitor36.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor36.metrics(iface49);
        monitor21.metrics(iface49);
        monitor21.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor21.metrics(iface54);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface54);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface49);
        org.junit.Assert.assertNotNull(iface54);
    }

    @Test
    public void test2244() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2244");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface5 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface5);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface5);
    }

    @Test
    public void test2245() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2245");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2246() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2246");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2247() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2247");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test2248() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2248");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2249() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2249");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor11 = new org.apache.storm.utils.Monitor();
        monitor11.setStream("hi!");
        monitor11.setTopology("hi!");
        monitor11.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor11.metrics(iface18);
        monitor0.metrics(iface18);
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor23.setTopology("");
        monitor23.setComponent("hi!");
        monitor23.setStream("");
        monitor23.setComponent("hi!");
        monitor23.setTopology("hi!");
        monitor23.setComponent("");
        monitor23.setStream("");
        monitor23.setComponent("");
        org.apache.storm.utils.Monitor monitor40 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor40.setTopology("");
        monitor40.setComponent("hi!");
        monitor40.setStream("hi!");
        monitor40.setTopology("hi!");
        monitor40.setStream("hi!");
        monitor40.setComponent("");
        org.apache.storm.utils.Monitor monitor53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor53.setInterval((int) (short) -1);
        monitor53.setInterval((int) 'a');
        monitor53.setInterval((int) ' ');
        monitor53.setStream("");
        monitor53.setWatch("hi!");
        monitor53.setComponent("");
        monitor53.setStream("hi!");
        org.apache.storm.utils.Monitor monitor68 = new org.apache.storm.utils.Monitor();
        monitor68.setStream("hi!");
        monitor68.setTopology("hi!");
        monitor68.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface75 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor68.metrics(iface75);
        monitor68.setComponent("");
        org.apache.storm.utils.Monitor monitor79 = new org.apache.storm.utils.Monitor();
        monitor79.setStream("hi!");
        monitor79.setTopology("hi!");
        monitor79.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface86 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor79.metrics(iface86);
        monitor68.metrics(iface86);
        monitor53.metrics(iface86);
        monitor40.metrics(iface86);
        monitor23.metrics(iface86);
        monitor0.metrics(iface86);
        org.junit.Assert.assertNotNull(iface7);
        org.junit.Assert.assertNotNull(iface18);
        org.junit.Assert.assertNotNull(monitor23);
        org.junit.Assert.assertNotNull(monitor40);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(iface75);
        org.junit.Assert.assertNotNull(iface86);
    }

    @Test
    public void test2250() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2250");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2251() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2251");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setTopology("hi!");
        monitor19.setComponent("");
        monitor19.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setTopology("hi!");
        monitor26.setComponent("");
        org.apache.storm.utils.Monitor monitor31 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor31.setTopology("");
        monitor31.setComponent("hi!");
        monitor31.setStream("");
        monitor31.setComponent("");
        monitor31.setTopology("");
        monitor31.setStream("");
        monitor31.setWatch("hi!");
        monitor31.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface48 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor31.metrics(iface48);
        monitor26.metrics(iface48);
        monitor19.metrics(iface48);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface48);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(monitor31);
        org.junit.Assert.assertNotNull(iface48);
    }

    @Test
    public void test2252() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2252");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2253() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2253");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2254() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2254");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2255() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2255");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setInterval((int) (short) 100);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2256() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2256");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor25 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor25.setInterval((int) (short) -1);
        monitor25.setInterval((int) 'a');
        monitor25.setStream("");
        monitor25.setWatch("hi!");
        monitor25.setInterval((int) (short) 0);
        monitor25.setComponent("");
        monitor25.setStream("");
        monitor25.setInterval((int) '4');
        monitor25.setInterval((int) (short) 100);
        monitor25.setInterval(0);
        monitor25.setInterval((int) 'a');
        org.apache.storm.utils.Monitor monitor48 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor48.setInterval((int) (short) -1);
        monitor48.setInterval((int) 'a');
        monitor48.setInterval((int) ' ');
        monitor48.setStream("");
        monitor48.setWatch("hi!");
        monitor48.setComponent("");
        monitor48.setWatch("");
        org.apache.storm.utils.Monitor monitor63 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor63.setInterval((int) (short) -1);
        monitor63.setInterval((int) 'a');
        monitor63.setStream("");
        monitor63.setWatch("");
        monitor63.setInterval((int) (byte) 1);
        monitor63.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface76 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor63.metrics(iface76);
        monitor48.metrics(iface76);
        monitor25.metrics(iface76);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface76);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor25);
        org.junit.Assert.assertNotNull(monitor48);
        org.junit.Assert.assertNotNull(monitor63);
        org.junit.Assert.assertNotNull(iface76);
    }

    @Test
    public void test2257() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2257");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 100);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2258() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2258");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 10);
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setInterval((int) ' ');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setComponent("");
        monitor17.setStream("hi!");
        org.apache.storm.utils.Monitor monitor32 = new org.apache.storm.utils.Monitor();
        monitor32.setStream("hi!");
        monitor32.setTopology("hi!");
        monitor32.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor32.metrics(iface39);
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor43 = new org.apache.storm.utils.Monitor();
        monitor43.setStream("hi!");
        monitor43.setTopology("hi!");
        monitor43.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor43.metrics(iface50);
        monitor32.metrics(iface50);
        monitor17.metrics(iface50);
        org.apache.storm.utils.Monitor monitor54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor54.setInterval((int) (short) -1);
        monitor54.setInterval((int) 'a');
        monitor54.setInterval((int) ' ');
        monitor54.setComponent("");
        monitor54.setTopology("hi!");
        monitor54.setInterval(10);
        org.apache.storm.utils.Monitor monitor67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor67.setInterval((int) (short) -1);
        monitor67.setInterval((int) 'a');
        monitor67.setInterval((int) ' ');
        monitor67.setComponent("");
        monitor67.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface78 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor67.metrics(iface78);
        monitor54.metrics(iface78);
        monitor17.metrics(iface78);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface78);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(iface39);
        org.junit.Assert.assertNotNull(iface50);
        org.junit.Assert.assertNotNull(monitor54);
        org.junit.Assert.assertNotNull(monitor67);
        org.junit.Assert.assertNotNull(iface78);
    }

    @Test
    public void test2259() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2259");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2260() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2260");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2261() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2261");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setInterval(100);
        monitor0.setInterval(10);
        monitor0.setInterval(100);
        monitor0.setInterval(0);
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2262() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2262");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2263() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2263");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 0);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2264() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2264");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2265() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2265");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2266() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2266");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2267() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2267");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2268() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2268");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2269() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2269");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2270() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2270");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test2271() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2271");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2272() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2272");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2273() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2273");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) ' ');
    }

    @Test
    public void test2274() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2274");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2275() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2275");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2276() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2276");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setTopology("");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2277() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2277");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2278() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2278");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2279() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2279");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2280() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2280");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) '#');
        monitor0.setWatch("hi!");
        monitor0.setInterval(1);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2281() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2281");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("");
        monitor15.setInterval((int) (byte) 1);
        monitor15.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor15.metrics(iface28);
        monitor0.metrics(iface28);
        monitor0.setInterval((int) (byte) -1);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(iface28);
    }

    @Test
    public void test2282() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2282");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2283() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2283");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2284() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2284");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2285() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2285");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
    }

    @Test
    public void test2286() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2286");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2287() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2287");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
    }

    @Test
    public void test2288() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2288");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2289() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2289");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2290() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2290");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2291() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2291");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass31 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass31);
    }

    @Test
    public void test2292() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2292");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
    }

    @Test
    public void test2293() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2293");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setStream("");
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setInterval(100);
        monitor13.setStream("");
        monitor13.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setTopology("hi!");
        monitor26.setComponent("");
        monitor26.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor33 = new org.apache.storm.utils.Monitor();
        monitor33.setStream("hi!");
        monitor33.setTopology("hi!");
        monitor33.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface40 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor33.metrics(iface40);
        monitor26.metrics(iface40);
        monitor13.metrics(iface40);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface40);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface40);
    }

    @Test
    public void test2294() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2294");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setWatch("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setInterval((int) (short) -1);
        monitor34.setInterval((int) 'a');
        monitor34.setStream("");
        monitor34.setWatch("");
        monitor34.setInterval((int) (byte) 1);
        monitor34.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor34.metrics(iface47);
        monitor19.metrics(iface47);
        monitor19.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor19.metrics(iface52);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface52);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(iface52);
    }

    @Test
    public void test2295() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2295");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setTopology("");
        monitor19.setInterval(100);
        monitor19.setComponent("hi!");
        monitor19.setTopology("hi!");
        monitor19.setInterval((int) (byte) 0);
        monitor19.setComponent("");
        monitor19.setInterval((int) (short) 1);
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setInterval((int) ' ');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setComponent("");
        monitor38.setWatch("");
        org.apache.storm.utils.Monitor monitor53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor53.setInterval((int) (short) -1);
        monitor53.setInterval((int) 'a');
        monitor53.setStream("");
        monitor53.setWatch("");
        monitor53.setInterval((int) (byte) 1);
        monitor53.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface66 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor53.metrics(iface66);
        monitor38.metrics(iface66);
        monitor19.metrics(iface66);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface66);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(iface66);
    }

    @Test
    public void test2296() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2296");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2297() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2297");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2298() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2298");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2299() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2299");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2300() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2300");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2301() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2301");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor21 = new org.apache.storm.utils.Monitor();
        monitor21.setStream("hi!");
        monitor21.setTopology("hi!");
        monitor21.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor21.metrics(iface28);
        monitor21.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = new org.apache.storm.utils.Monitor();
        monitor32.setStream("hi!");
        monitor32.setTopology("hi!");
        monitor32.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor32.metrics(iface39);
        monitor21.metrics(iface39);
        monitor0.metrics(iface39);
        monitor0.setTopology("");
        monitor0.setTopology("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface28);
        org.junit.Assert.assertNotNull(iface39);
    }

    @Test
    public void test2302() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2302");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2303() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2303");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
    }

    @Test
    public void test2304() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2304");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2305() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2305");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setInterval(100);
        monitor0.setInterval(10);
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2306() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2306");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setTopology("hi!");
        monitor13.setComponent("");
        monitor13.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor20 = new org.apache.storm.utils.Monitor();
        monitor20.setStream("hi!");
        monitor20.setTopology("hi!");
        monitor20.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface27 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor20.metrics(iface27);
        monitor13.metrics(iface27);
        monitor0.metrics(iface27);
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(iface27);
    }

    @Test
    public void test2307() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2307");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2308() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2308");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor23 = new org.apache.storm.utils.Monitor();
        monitor23.setStream("hi!");
        monitor23.setTopology("hi!");
        monitor23.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor23.metrics(iface30);
        monitor23.setWatch("hi!");
        monitor23.setStream("");
        monitor23.setStream("hi!");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setInterval((int) (short) 0);
        monitor38.setComponent("");
        monitor38.setStream("");
        monitor38.setInterval((int) '4');
        monitor38.setStream("");
        monitor38.setWatch("hi!");
        monitor38.setComponent("");
        monitor38.setStream("hi!");
        monitor38.setTopology("hi!");
        monitor38.setStream("hi!");
        org.apache.storm.utils.Monitor monitor67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor67.setInterval((int) (short) -1);
        monitor67.setInterval((int) 'a');
        monitor67.setInterval((int) ' ');
        monitor67.setComponent("");
        monitor67.setTopology("hi!");
        monitor67.setInterval(10);
        org.apache.storm.utils.Monitor monitor80 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor80.setInterval((int) (short) -1);
        monitor80.setInterval((int) 'a');
        monitor80.setInterval((int) ' ');
        monitor80.setComponent("");
        monitor80.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface91 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor80.metrics(iface91);
        monitor67.metrics(iface91);
        monitor38.metrics(iface91);
        monitor23.metrics(iface91);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface91);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface30);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor67);
        org.junit.Assert.assertNotNull(monitor80);
        org.junit.Assert.assertNotNull(iface91);
    }

    @Test
    public void test2309() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2309");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor7.setTopology("hi!");
        monitor7.setComponent("");
        org.apache.storm.utils.Monitor monitor12 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor12.setTopology("");
        monitor12.setComponent("hi!");
        monitor12.setStream("");
        monitor12.setComponent("");
        monitor12.setTopology("");
        monitor12.setStream("");
        monitor12.setWatch("hi!");
        monitor12.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface29 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor12.metrics(iface29);
        monitor7.metrics(iface29);
        monitor0.metrics(iface29);
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor35 = new org.apache.storm.utils.Monitor();
        monitor35.setStream("hi!");
        monitor35.setTopology("hi!");
        monitor35.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor35.metrics(iface42);
        monitor35.setComponent("");
        org.apache.storm.utils.Monitor monitor46 = new org.apache.storm.utils.Monitor();
        monitor46.setStream("hi!");
        monitor46.setTopology("hi!");
        monitor46.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor46.metrics(iface53);
        monitor35.metrics(iface53);
        monitor0.metrics(iface53);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor7);
        org.junit.Assert.assertNotNull(monitor12);
        org.junit.Assert.assertNotNull(iface29);
        org.junit.Assert.assertNotNull(iface42);
        org.junit.Assert.assertNotNull(iface53);
    }

    @Test
    public void test2310() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2310");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2311() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2311");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2312() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2312");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2313() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2313");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2314() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2314");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2315() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2315");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2316() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2316");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2317() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2317");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        org.apache.storm.generated.Nimbus.Iface iface23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface23);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface23);
    }

    @Test
    public void test2318() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2318");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test2319() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2319");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2320() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2320");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2321() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2321");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2322() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2322");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2323() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2323");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2324() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2324");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setWatch("");
        org.apache.storm.generated.Nimbus.Iface iface15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor0.metrics(iface15);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface15);
    }

    @Test
    public void test2325() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2325");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2326() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2326");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((-1));
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2327() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2327");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setInterval((int) ' ');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setComponent("");
        monitor15.setComponent("");
        monitor15.setWatch("");
        org.apache.storm.utils.Monitor monitor32 = new org.apache.storm.utils.Monitor();
        monitor32.setStream("hi!");
        monitor32.setTopology("hi!");
        monitor32.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor32.metrics(iface39);
        monitor15.metrics(iface39);
        monitor0.metrics(iface39);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(iface39);
    }

    @Test
    public void test2328() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2328");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2329() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2329");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setInterval((int) ' ');
        monitor13.setComponent("");
        monitor13.setTopology("hi!");
        monitor13.setInterval(10);
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setInterval((int) ' ');
        monitor26.setComponent("");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor26.metrics(iface37);
        monitor13.metrics(iface37);
        monitor0.metrics(iface37);
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass43 = monitor0.getClass();
        org.junit.Assert.assertNotNull(iface7);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface37);
        org.junit.Assert.assertNotNull(wildcardClass43);
    }

    @Test
    public void test2330() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2330");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2331() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2331");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2332() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2332");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2333() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2333");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2334() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2334");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2335() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2335");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setInterval((int) (short) -1);
        monitor21.setInterval((int) 'a');
        monitor21.setStream("");
        monitor21.setWatch("");
        monitor21.setInterval((int) (byte) 1);
        monitor21.setComponent("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setInterval((int) (short) -1);
        monitor34.setInterval((int) 'a');
        monitor34.setStream("");
        monitor34.setWatch("");
        monitor34.setInterval((int) (byte) 1);
        monitor34.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor34.metrics(iface47);
        monitor21.metrics(iface47);
        org.apache.storm.utils.Monitor monitor50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor50.setInterval((int) (short) -1);
        monitor50.setInterval((int) 'a');
        monitor50.setStream("");
        monitor50.setWatch("");
        monitor50.setInterval((int) (byte) 1);
        monitor50.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface63 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor50.metrics(iface63);
        monitor21.metrics(iface63);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface63);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(monitor50);
        org.junit.Assert.assertNotNull(iface63);
    }

    @Test
    public void test2336() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2336");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2337() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2337");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setInterval(10);
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setTopology("hi!");
        monitor21.setComponent("");
        monitor21.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setTopology("hi!");
        monitor28.setComponent("");
        org.apache.storm.utils.Monitor monitor33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor33.setTopology("");
        monitor33.setComponent("hi!");
        monitor33.setStream("");
        monitor33.setComponent("");
        monitor33.setTopology("");
        monitor33.setStream("");
        monitor33.setWatch("hi!");
        monitor33.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor33.metrics(iface50);
        monitor28.metrics(iface50);
        monitor21.metrics(iface50);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface50);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(monitor33);
        org.junit.Assert.assertNotNull(iface50);
    }

    @Test
    public void test2338() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2338");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2339() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2339");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        org.apache.storm.utils.Monitor monitor9 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor9.setTopology("");
        monitor9.setComponent("hi!");
        monitor9.setStream("");
        monitor9.setComponent("hi!");
        monitor9.setTopology("hi!");
        monitor9.setComponent("");
        monitor9.setStream("");
        monitor9.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setTopology("");
        monitor26.setComponent("hi!");
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        monitor26.setComponent("");
        org.apache.storm.utils.Monitor monitor39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor39.setInterval((int) (short) -1);
        monitor39.setInterval((int) 'a');
        monitor39.setInterval((int) ' ');
        monitor39.setStream("");
        monitor39.setWatch("hi!");
        monitor39.setComponent("");
        monitor39.setStream("hi!");
        org.apache.storm.utils.Monitor monitor54 = new org.apache.storm.utils.Monitor();
        monitor54.setStream("hi!");
        monitor54.setTopology("hi!");
        monitor54.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor54.metrics(iface61);
        monitor54.setComponent("");
        org.apache.storm.utils.Monitor monitor65 = new org.apache.storm.utils.Monitor();
        monitor65.setStream("hi!");
        monitor65.setTopology("hi!");
        monitor65.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor65.metrics(iface72);
        monitor54.metrics(iface72);
        monitor39.metrics(iface72);
        monitor26.metrics(iface72);
        monitor9.metrics(iface72);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface72);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor9);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(monitor39);
        org.junit.Assert.assertNotNull(iface61);
        org.junit.Assert.assertNotNull(iface72);
    }

    @Test
    public void test2340() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2340");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2341() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2341");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("");
    }

    @Test
    public void test2342() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2342");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2343() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2343");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2344() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2344");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2345() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2345");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) ' ');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2346() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2346");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setTopology("");
        monitor15.setInterval((int) '4');
        monitor15.setTopology("hi!");
        monitor15.setStream("");
        monitor15.setComponent("");
        monitor15.setInterval((int) (short) 0);
        monitor15.setInterval((int) (byte) 100);
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setStream("");
        monitor34.setTopology("");
        monitor34.setTopology("hi!");
        monitor34.setInterval(100);
        monitor34.setStream("");
        monitor34.setComponent("");
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setTopology("hi!");
        monitor47.setComponent("");
        monitor47.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor54 = new org.apache.storm.utils.Monitor();
        monitor54.setStream("hi!");
        monitor54.setTopology("hi!");
        monitor54.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor54.metrics(iface61);
        monitor47.metrics(iface61);
        monitor34.metrics(iface61);
        monitor15.metrics(iface61);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface61);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(iface61);
    }

    @Test
    public void test2347() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2347");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setInterval(100);
        monitor0.setInterval((int) (byte) -1);
    }

    @Test
    public void test2348() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2348");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) 10);
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2349() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2349");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setInterval(10);
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2350() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2350");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
    }

    @Test
    public void test2351() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2351");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setTopology("hi!");
        monitor15.setComponent("");
        monitor15.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor22.setTopology("hi!");
        monitor22.setComponent("");
        org.apache.storm.utils.Monitor monitor27 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor27.setTopology("");
        monitor27.setComponent("hi!");
        monitor27.setStream("");
        monitor27.setComponent("");
        monitor27.setTopology("");
        monitor27.setStream("");
        monitor27.setWatch("hi!");
        monitor27.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor27.metrics(iface44);
        monitor22.metrics(iface44);
        monitor15.metrics(iface44);
        monitor0.metrics(iface44);
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor22);
        org.junit.Assert.assertNotNull(monitor27);
        org.junit.Assert.assertNotNull(iface44);
    }

    @Test
    public void test2352() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2352");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2353() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2353");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2354() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2354");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2355() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2355");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("hi!");
    }

    @Test
    public void test2356() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2356");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor15.metrics(iface22);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = new org.apache.storm.utils.Monitor();
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor26.metrics(iface33);
        monitor15.metrics(iface33);
        monitor0.metrics(iface33);
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(iface33);
    }

    @Test
    public void test2357() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2357");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2358() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2358");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setWatch("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setInterval((int) (short) -1);
        monitor34.setInterval((int) 'a');
        monitor34.setStream("");
        monitor34.setWatch("");
        monitor34.setInterval((int) (byte) 1);
        monitor34.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor34.metrics(iface47);
        monitor19.metrics(iface47);
        monitor19.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor19.metrics(iface52);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface52);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(iface52);
    }

    @Test
    public void test2359() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2359");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval(1);
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2360() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2360");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setTopology("");
        monitor19.setInterval((int) '4');
        monitor19.setTopology("hi!");
        monitor19.setInterval((-1));
        monitor19.setStream("");
        monitor19.setInterval((int) ' ');
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setStream("");
        monitor38.setTopology("");
        monitor38.setTopology("hi!");
        monitor38.setComponent("");
        monitor38.setComponent("hi!");
        monitor38.setComponent("");
        org.apache.storm.utils.Monitor monitor51 = new org.apache.storm.utils.Monitor();
        monitor51.setStream("hi!");
        monitor51.setTopology("hi!");
        monitor51.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor51.metrics(iface58);
        monitor51.setComponent("");
        org.apache.storm.utils.Monitor monitor62 = new org.apache.storm.utils.Monitor();
        monitor62.setStream("hi!");
        monitor62.setTopology("hi!");
        monitor62.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface69 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor62.metrics(iface69);
        monitor51.metrics(iface69);
        monitor38.metrics(iface69);
        monitor19.metrics(iface69);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface69);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(iface58);
        org.junit.Assert.assertNotNull(iface69);
    }

    @Test
    public void test2361() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2361");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setInterval((int) (byte) 0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2362() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2362");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2363() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2363");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2364() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2364");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2365() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2365");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2366() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2366");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setTopology("hi!");
    }

    @Test
    public void test2367() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2367");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2368() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2368");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) ' ');
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setInterval((int) (short) 0);
        monitor15.setComponent("");
        monitor15.setStream("");
        monitor15.setInterval((int) '4');
        monitor15.setStream("");
        monitor15.setWatch("");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setStream("");
        monitor36.setWatch("");
        monitor36.setInterval((int) (byte) 1);
        monitor36.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor36.metrics(iface49);
        org.apache.storm.utils.Monitor monitor51 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor51.setInterval((int) (short) -1);
        monitor51.setInterval((int) 'a');
        monitor51.setInterval((int) ' ');
        monitor51.setInterval((int) (byte) -1);
        monitor51.setInterval((int) (byte) 10);
        monitor51.setComponent("");
        org.apache.storm.utils.Monitor monitor64 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor64.setInterval((int) (short) -1);
        monitor64.setInterval((int) 'a');
        monitor64.setInterval((int) ' ');
        monitor64.setStream("");
        monitor64.setWatch("hi!");
        monitor64.setComponent("");
        monitor64.setComponent("");
        monitor64.setWatch("");
        org.apache.storm.utils.Monitor monitor81 = new org.apache.storm.utils.Monitor();
        monitor81.setStream("hi!");
        monitor81.setTopology("hi!");
        monitor81.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface88 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor81.metrics(iface88);
        monitor64.metrics(iface88);
        monitor51.metrics(iface88);
        monitor36.metrics(iface88);
        monitor15.metrics(iface88);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface88);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface49);
        org.junit.Assert.assertNotNull(monitor51);
        org.junit.Assert.assertNotNull(monitor64);
        org.junit.Assert.assertNotNull(iface88);
    }

    @Test
    public void test2369() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2369");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2370() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2370");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test2371() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2371");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval(1);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2372() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2372");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2373() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2373");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2374() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2374");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2375() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2375");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setInterval(10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2376() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2376");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
    }

    @Test
    public void test2377() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2377");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setInterval(100);
        monitor0.setInterval(10);
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2378() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2378");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2379() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2379");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2380() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2380");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2381() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2381");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor15.metrics(iface22);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = new org.apache.storm.utils.Monitor();
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor26.metrics(iface33);
        monitor15.metrics(iface33);
        monitor0.metrics(iface33);
        org.apache.storm.utils.Monitor monitor37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor37.setInterval((int) (short) -1);
        monitor37.setInterval((int) 'a');
        monitor37.setInterval((int) ' ');
        monitor37.setComponent("");
        monitor37.setTopology("hi!");
        monitor37.setInterval(10);
        org.apache.storm.utils.Monitor monitor50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor50.setInterval((int) (short) -1);
        monitor50.setInterval((int) 'a');
        monitor50.setInterval((int) ' ');
        monitor50.setComponent("");
        monitor50.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor50.metrics(iface61);
        monitor37.metrics(iface61);
        monitor0.metrics(iface61);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(iface33);
        org.junit.Assert.assertNotNull(monitor37);
        org.junit.Assert.assertNotNull(monitor50);
        org.junit.Assert.assertNotNull(iface61);
    }

    @Test
    public void test2382() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2382");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2383() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2383");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2384() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2384");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2385() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2385");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setInterval((int) ' ');
        monitor15.setInterval((int) (byte) -1);
        monitor15.setInterval((int) (byte) 10);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setInterval((int) ' ');
        monitor28.setStream("");
        monitor28.setWatch("hi!");
        monitor28.setComponent("");
        monitor28.setComponent("");
        monitor28.setWatch("");
        org.apache.storm.utils.Monitor monitor45 = new org.apache.storm.utils.Monitor();
        monitor45.setStream("hi!");
        monitor45.setTopology("hi!");
        monitor45.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor45.metrics(iface52);
        monitor28.metrics(iface52);
        monitor15.metrics(iface52);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface52);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface52);
    }

    @Test
    public void test2386() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2386");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
    }

    @Test
    public void test2387() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2387");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setInterval(1);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2388() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2388");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) 'a');
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor11 = new org.apache.storm.utils.Monitor();
        monitor11.setStream("hi!");
        monitor11.setTopology("hi!");
        monitor11.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor11.metrics(iface18);
        monitor11.setWatch("hi!");
        monitor11.setStream("");
        org.apache.storm.utils.Monitor monitor24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor24.setInterval((int) (short) -1);
        monitor24.setInterval((int) 'a');
        monitor24.setInterval((int) ' ');
        monitor24.setComponent("");
        monitor24.setTopology("hi!");
        monitor24.setInterval(10);
        org.apache.storm.utils.Monitor monitor37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor37.setInterval((int) (short) -1);
        monitor37.setInterval((int) 'a');
        monitor37.setInterval((int) ' ');
        monitor37.setComponent("");
        monitor37.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface48 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor37.metrics(iface48);
        monitor24.metrics(iface48);
        monitor11.metrics(iface48);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface48);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface18);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor37);
        org.junit.Assert.assertNotNull(iface48);
    }

    @Test
    public void test2389() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2389");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2390() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2390");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test2391() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2391");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval(100);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2392() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2392");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2393() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2393");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor21 = new org.apache.storm.utils.Monitor();
        monitor21.setStream("hi!");
        monitor21.setTopology("hi!");
        monitor21.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor21.metrics(iface28);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface28);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface28);
    }

    @Test
    public void test2394() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2394");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2395() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2395");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2396() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2396");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2397() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2397");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2398() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2398");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2399() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2399");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor17 = new org.apache.storm.utils.Monitor();
        monitor17.setStream("hi!");
        monitor17.setTopology("hi!");
        monitor17.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor17.metrics(iface24);
        monitor0.metrics(iface24);
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface24);
    }

    @Test
    public void test2400() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2400");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
    }

    @Test
    public void test2401() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2401");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2402() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2402");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setStream("");
        monitor13.setWatch("");
        monitor13.setInterval((int) (byte) 1);
        monitor13.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setStream("");
        monitor26.setWatch("");
        monitor26.setInterval((int) (byte) 1);
        monitor26.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor26.metrics(iface39);
        monitor13.metrics(iface39);
        org.apache.storm.utils.Monitor monitor42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor42.setInterval((int) (short) -1);
        monitor42.setInterval((int) 'a');
        monitor42.setStream("");
        monitor42.setWatch("");
        monitor42.setInterval((int) (byte) 1);
        monitor42.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface55 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor42.metrics(iface55);
        monitor13.metrics(iface55);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface55);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface39);
        org.junit.Assert.assertNotNull(monitor42);
        org.junit.Assert.assertNotNull(iface55);
    }

    @Test
    public void test2403() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2403");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) ' ');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2404() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2404");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2405() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2405");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2406() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2406");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
    }

    @Test
    public void test2407() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2407");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2408() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2408");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2409() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2409");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setInterval((int) ' ');
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor15.metrics(iface22);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor26 = new org.apache.storm.utils.Monitor();
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor26.metrics(iface33);
        monitor15.metrics(iface33);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface33);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(iface33);
    }

    @Test
    public void test2410() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2410");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval(1);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2411() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2411");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2412() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2412");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) -1);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2413() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2413");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2414() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2414");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2415() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2415");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2416() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2416");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2417() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2417");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2418() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2418");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (short) 0);
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setStream("");
        monitor19.setWatch("");
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("");
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setInterval((int) ' ');
        monitor36.setComponent("");
        monitor36.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor36.metrics(iface47);
        monitor19.metrics(iface47);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface47);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface47);
    }

    @Test
    public void test2419() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2419");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2420() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2420");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface19);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface19);
    }

    @Test
    public void test2421() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2421");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2422() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2422");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2423() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2423");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setInterval(100);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2424() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2424");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setInterval(10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2425() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2425");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2426() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2426");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '#');
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test2427() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2427");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2428() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2428");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2429() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2429");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '#');
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2430() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2430");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2431() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2431");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setInterval(10);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2432() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2432");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2433() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2433");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2434() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2434");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2435() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2435");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 0);
    }

    @Test
    public void test2436() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2436");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2437() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2437");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2438() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2438");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test2439() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2439");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 1);
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test2440() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2440");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2441() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2441");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2442() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2442");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2443() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2443");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor0.metrics(iface11);
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) ' ');
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface11);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test2444() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2444");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2445() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2445");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2446() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2446");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setInterval((int) ' ');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setComponent("");
        monitor15.setComponent("");
        monitor15.setWatch("");
        org.apache.storm.utils.Monitor monitor32 = new org.apache.storm.utils.Monitor();
        monitor32.setStream("hi!");
        monitor32.setTopology("hi!");
        monitor32.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor32.metrics(iface39);
        monitor15.metrics(iface39);
        monitor0.metrics(iface39);
        monitor0.setInterval(0);
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(iface39);
    }

    @Test
    public void test2447() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2447");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2448() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2448");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2449() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2449");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setInterval((int) ' ');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setComponent("");
        monitor17.setWatch("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setInterval((int) (byte) 1);
        monitor32.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor32.metrics(iface45);
        monitor17.metrics(iface45);
        monitor17.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor17.metrics(iface50);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface50);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface45);
        org.junit.Assert.assertNotNull(iface50);
    }

    @Test
    public void test2450() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2450");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 0);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2451() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2451");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
    }

    @Test
    public void test2452() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2452");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2453() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2453");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor25 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor25.setInterval((int) (short) -1);
        monitor25.setInterval((int) 'a');
        monitor25.setStream("");
        monitor25.setWatch("");
        monitor25.setInterval((int) (byte) 1);
        monitor25.setComponent("");
        org.apache.storm.utils.Monitor monitor38 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor38.setInterval((int) (short) -1);
        monitor38.setInterval((int) 'a');
        monitor38.setStream("");
        monitor38.setWatch("");
        monitor38.setInterval((int) (byte) 1);
        monitor38.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface51 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor38.metrics(iface51);
        monitor25.metrics(iface51);
        org.apache.storm.utils.Monitor monitor54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor54.setInterval((int) (short) -1);
        monitor54.setInterval((int) 'a');
        monitor54.setStream("");
        monitor54.setWatch("");
        monitor54.setInterval((int) (byte) 1);
        monitor54.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor54.metrics(iface67);
        monitor25.metrics(iface67);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface67);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor25);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(iface51);
        org.junit.Assert.assertNotNull(monitor54);
        org.junit.Assert.assertNotNull(iface67);
    }

    @Test
    public void test2454() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2454");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor17 = new org.apache.storm.utils.Monitor();
        monitor17.setStream("hi!");
        monitor17.setTopology("hi!");
        monitor17.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor17.metrics(iface24);
        monitor17.setComponent("");
        org.apache.storm.utils.Monitor monitor28 = new org.apache.storm.utils.Monitor();
        monitor28.setStream("hi!");
        monitor28.setTopology("hi!");
        monitor28.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface35 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor28.metrics(iface35);
        monitor17.metrics(iface35);
        monitor0.metrics(iface35);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface24);
        org.junit.Assert.assertNotNull(iface35);
    }

    @Test
    public void test2455() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2455");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 100);
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setTopology("");
        monitor15.setComponent("hi!");
        monitor15.setStream("");
        monitor15.setComponent("");
        monitor15.setTopology("");
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setTopology("hi!");
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setInterval((int) (short) -1);
        monitor34.setInterval((int) 'a');
        monitor34.setInterval((int) ' ');
        monitor34.setStream("");
        monitor34.setWatch("hi!");
        monitor34.setComponent("");
        monitor34.setWatch("");
        org.apache.storm.utils.Monitor monitor49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor49.setInterval((int) (short) -1);
        monitor49.setInterval((int) 'a');
        monitor49.setStream("");
        monitor49.setWatch("");
        monitor49.setInterval((int) (byte) 1);
        monitor49.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface62 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor49.metrics(iface62);
        monitor34.metrics(iface62);
        monitor15.metrics(iface62);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface62);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(monitor49);
        org.junit.Assert.assertNotNull(iface62);
    }

    @Test
    public void test2456() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2456");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2457() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2457");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setInterval((int) '4');
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2458() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2458");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) '4');
    }

    @Test
    public void test2459() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2459");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2460() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2460");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2461() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2461");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2462() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2462");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setInterval((int) ' ');
        monitor11.setStream("");
        monitor11.setWatch("hi!");
        monitor11.setComponent("");
        monitor11.setWatch("");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setStream("");
        monitor26.setWatch("");
        monitor26.setInterval((int) (byte) 1);
        monitor26.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor26.metrics(iface39);
        monitor11.metrics(iface39);
        monitor11.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor11.metrics(iface44);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface44);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface39);
        org.junit.Assert.assertNotNull(iface44);
    }

    @Test
    public void test2463() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2463");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2464() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2464");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2465() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2465");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2466() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2466");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2467() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2467");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test2468() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2468");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2469() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2469");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2470() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2470");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2471() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2471");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2472() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2472");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval(1);
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test2473() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2473");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 0);
        monitor0.setInterval((int) (short) 1);
    }

    @Test
    public void test2474() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2474");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2475() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2475");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("");
        monitor15.setInterval((int) ' ');
        monitor15.setStream("");
        monitor15.setWatch("");
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setComponent("");
        monitor32.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor32.metrics(iface43);
        monitor15.metrics(iface43);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface43);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface43);
    }

    @Test
    public void test2476() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2476");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test2477() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest4.test2477");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((-1));
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }
}


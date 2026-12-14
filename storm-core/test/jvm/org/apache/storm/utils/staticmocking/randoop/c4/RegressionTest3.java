package org.apache.storm.utils.staticmocking.randoop.c4;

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
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(10);
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1502() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1502");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1503() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1503");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor11 = new org.apache.storm.utils.Monitor();
        monitor11.setStream("hi!");
        monitor11.setTopology("hi!");
        monitor11.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor11.metrics(iface18);
        monitor11.setComponent("");
        org.apache.storm.utils.Monitor monitor22 = new org.apache.storm.utils.Monitor();
        monitor22.setStream("hi!");
        monitor22.setTopology("hi!");
        monitor22.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface29 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor22.metrics(iface29);
        monitor11.metrics(iface29);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface29);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface18);
        org.junit.Assert.assertNotNull(iface29);
    }

    @Test
    public void test1504() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1504");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1505() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1505");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor23.setInterval((int) (short) -1);
        monitor23.setInterval((int) 'a');
        monitor23.setStream("");
        monitor23.setWatch("hi!");
        monitor23.setInterval((int) (short) 0);
        monitor23.setComponent("");
        monitor23.setStream("");
        monitor23.setInterval((int) '4');
        monitor23.setInterval((int) (short) 100);
        monitor23.setInterval(0);
        monitor23.setInterval((int) 'a');
        org.apache.storm.utils.Monitor monitor46 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor46.setInterval((int) (short) -1);
        monitor46.setInterval((int) 'a');
        monitor46.setInterval((int) ' ');
        monitor46.setStream("");
        monitor46.setWatch("hi!");
        monitor46.setComponent("");
        monitor46.setWatch("");
        org.apache.storm.utils.Monitor monitor61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor61.setInterval((int) (short) -1);
        monitor61.setInterval((int) 'a');
        monitor61.setStream("");
        monitor61.setWatch("");
        monitor61.setInterval((int) (byte) 1);
        monitor61.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface74 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor61.metrics(iface74);
        monitor46.metrics(iface74);
        monitor23.metrics(iface74);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface74);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor23);
        org.junit.Assert.assertNotNull(monitor46);
        org.junit.Assert.assertNotNull(monitor61);
        org.junit.Assert.assertNotNull(iface74);
    }

    @Test
    public void test1506() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1506");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((-1));
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1507() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1507");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1508() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1508");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1509() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1509");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 10);
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setStream("");
        monitor17.setWatch("");
        monitor17.setInterval((int) (byte) 1);
        monitor17.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor17.metrics(iface30);
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setInterval((int) (byte) -1);
        monitor32.setInterval((int) (byte) 10);
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor45.setInterval((int) (short) -1);
        monitor45.setInterval((int) 'a');
        monitor45.setInterval((int) ' ');
        monitor45.setStream("");
        monitor45.setWatch("hi!");
        monitor45.setComponent("");
        monitor45.setComponent("");
        monitor45.setWatch("");
        org.apache.storm.utils.Monitor monitor62 = new org.apache.storm.utils.Monitor();
        monitor62.setStream("hi!");
        monitor62.setTopology("hi!");
        monitor62.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface69 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor62.metrics(iface69);
        monitor45.metrics(iface69);
        monitor32.metrics(iface69);
        monitor17.metrics(iface69);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface69);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(iface30);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor45);
        org.junit.Assert.assertNotNull(iface69);
    }

    @Test
    public void test1510() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1510");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) 'a');
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1511() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1511");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
    }

    @Test
    public void test1512() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1512");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1513() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1513");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1514() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1514");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setInterval((int) (short) -1);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1515() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1515");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1516() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1516");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 100);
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
        monitor19.setTopology("hi!");
        monitor19.setStream("hi!");
        org.apache.storm.utils.Monitor monitor48 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor48.setInterval((int) (short) -1);
        monitor48.setInterval((int) 'a');
        monitor48.setInterval((int) ' ');
        monitor48.setComponent("");
        monitor48.setTopology("hi!");
        monitor48.setInterval(10);
        org.apache.storm.utils.Monitor monitor61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor61.setInterval((int) (short) -1);
        monitor61.setInterval((int) 'a');
        monitor61.setInterval((int) ' ');
        monitor61.setComponent("");
        monitor61.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor61.metrics(iface72);
        monitor48.metrics(iface72);
        monitor19.metrics(iface72);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface72);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor48);
        org.junit.Assert.assertNotNull(monitor61);
        org.junit.Assert.assertNotNull(iface72);
    }

    @Test
    public void test1517() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1517");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1518() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1518");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor3 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor3.setInterval((int) (short) -1);
        monitor3.setInterval((int) 'a');
        monitor3.setStream("");
        monitor3.setWatch("hi!");
        monitor3.setInterval((int) (short) 0);
        monitor3.setComponent("");
        monitor3.setStream("hi!");
        monitor3.setInterval((int) (byte) 1);
        org.apache.storm.utils.Monitor monitor20 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor20.setInterval((int) (short) -1);
        monitor20.setInterval((int) 'a');
        monitor20.setInterval((int) ' ');
        monitor20.setComponent("");
        monitor20.setTopology("hi!");
        monitor20.setInterval(10);
        org.apache.storm.utils.Monitor monitor33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor33.setInterval((int) (short) -1);
        monitor33.setInterval((int) 'a');
        monitor33.setInterval((int) ' ');
        monitor33.setComponent("");
        monitor33.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor33.metrics(iface44);
        monitor20.metrics(iface44);
        monitor3.metrics(iface44);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface44);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor3);
        org.junit.Assert.assertNotNull(monitor20);
        org.junit.Assert.assertNotNull(monitor33);
        org.junit.Assert.assertNotNull(iface44);
    }

    @Test
    public void test1519() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1519");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1520() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1520");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1521() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1521");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval(0);
        java.lang.Class<?> wildcardClass7 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1522() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1522");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1523() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1523");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval(0);
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1524() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1524");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass7 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1525() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1525");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1526() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1526");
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
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1527() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1527");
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
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1528() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1528");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1529() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1529");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) ' ');
        org.apache.storm.generated.Nimbus.Iface iface17 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.generated.Nimbus$Iface.getTopologyInfoByNameWithOpts(String, org.apache.storm.generated.GetInfoOptions)\" because \"client\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1530() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1530");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1531() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1531");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor7.setInterval((int) (short) -1);
        monitor7.setInterval((int) 'a');
        monitor7.setTopology("");
        monitor7.setInterval(100);
        monitor7.setComponent("hi!");
        monitor7.setTopology("hi!");
        monitor7.setInterval((int) (byte) 0);
        monitor7.setComponent("");
        monitor7.setInterval((int) (short) 1);
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setInterval((int) ' ');
        monitor26.setStream("");
        monitor26.setWatch("hi!");
        monitor26.setComponent("");
        monitor26.setWatch("");
        org.apache.storm.utils.Monitor monitor41 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor41.setInterval((int) (short) -1);
        monitor41.setInterval((int) 'a');
        monitor41.setStream("");
        monitor41.setWatch("");
        monitor41.setInterval((int) (byte) 1);
        monitor41.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor41.metrics(iface54);
        monitor26.metrics(iface54);
        monitor7.metrics(iface54);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface54);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor7);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(monitor41);
        org.junit.Assert.assertNotNull(iface54);
    }

    @Test
    public void test1532() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1532");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1533() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1533");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setWatch("");
        monitor0.setInterval(1);
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1534() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1534");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1535() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1535");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1536() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1536");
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
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1537() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1537");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1538() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1538");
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
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1539() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1539");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1540() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1540");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1541() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1541");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setInterval(100);
        monitor0.setInterval(0);
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 1);
        org.apache.storm.generated.Nimbus.Iface iface17 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface17);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1542() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1542");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass7 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass7);
    }

    @Test
    public void test1543() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1543");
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
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setStream("");
        monitor19.setTopology("");
        monitor19.setTopology("hi!");
        monitor19.setTopology("");
        monitor19.setComponent("");
        monitor19.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setStream("");
        monitor32.setTopology("");
        monitor32.setTopology("hi!");
        monitor32.setInterval(100);
        monitor32.setStream("");
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor45.setTopology("hi!");
        monitor45.setComponent("");
        monitor45.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor52 = new org.apache.storm.utils.Monitor();
        monitor52.setStream("hi!");
        monitor52.setTopology("hi!");
        monitor52.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface59 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor52.metrics(iface59);
        monitor45.metrics(iface59);
        monitor32.metrics(iface59);
        monitor19.metrics(iface59);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface59);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor45);
        org.junit.Assert.assertNotNull(iface59);
    }

    @Test
    public void test1544() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1544");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1545() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1545");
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
    public void test1546() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1546");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 0);
    }

    @Test
    public void test1547() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1547");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1548() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1548");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1549() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1549");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setStream("");
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setInterval(100);
        monitor13.setWatch("");
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setStream("hi!");
        monitor13.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setInterval((int) ' ');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor49.setInterval((int) (short) -1);
        monitor49.setInterval((int) 'a');
        monitor49.setInterval((int) ' ');
        monitor49.setComponent("");
        monitor49.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor49.metrics(iface60);
        monitor32.metrics(iface60);
        monitor13.metrics(iface60);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface60);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor49);
        org.junit.Assert.assertNotNull(iface60);
    }

    @Test
    public void test1550() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1550");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1551() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1551");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setInterval((int) 'a');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1552() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1552");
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
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1553() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1553");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("");
        monitor15.setInterval((int) (byte) 1);
        monitor15.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor15.metrics(iface28);
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setInterval((int) (short) -1);
        monitor30.setInterval((int) 'a');
        monitor30.setInterval((int) ' ');
        monitor30.setInterval((int) (byte) -1);
        monitor30.setInterval((int) (byte) 10);
        monitor30.setComponent("");
        org.apache.storm.utils.Monitor monitor43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor43.setInterval((int) (short) -1);
        monitor43.setInterval((int) 'a');
        monitor43.setInterval((int) ' ');
        monitor43.setStream("");
        monitor43.setWatch("hi!");
        monitor43.setComponent("");
        monitor43.setComponent("");
        monitor43.setWatch("");
        org.apache.storm.utils.Monitor monitor60 = new org.apache.storm.utils.Monitor();
        monitor60.setStream("hi!");
        monitor60.setTopology("hi!");
        monitor60.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor60.metrics(iface67);
        monitor43.metrics(iface67);
        monitor30.metrics(iface67);
        monitor15.metrics(iface67);
        monitor0.metrics(iface67);
        org.apache.storm.utils.Monitor monitor73 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor73.setTopology("hi!");
        monitor73.setComponent("");
        org.apache.storm.utils.Monitor monitor78 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor78.setTopology("");
        monitor78.setComponent("hi!");
        monitor78.setStream("");
        monitor78.setComponent("");
        monitor78.setTopology("");
        monitor78.setStream("");
        monitor78.setWatch("hi!");
        monitor78.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface95 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor78.metrics(iface95);
        monitor73.metrics(iface95);
        monitor0.metrics(iface95);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(iface28);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(monitor43);
        org.junit.Assert.assertNotNull(iface67);
        org.junit.Assert.assertNotNull(monitor73);
        org.junit.Assert.assertNotNull(monitor78);
        org.junit.Assert.assertNotNull(iface95);
    }

    @Test
    public void test1554() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1554");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1555() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1555");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1556() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1556");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 10);
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setInterval((int) ' ');
        monitor13.setStream("");
        monitor13.setWatch("hi!");
        monitor13.setComponent("");
        monitor13.setComponent("");
        monitor13.setWatch("");
        org.apache.storm.utils.Monitor monitor30 = new org.apache.storm.utils.Monitor();
        monitor30.setStream("hi!");
        monitor30.setTopology("hi!");
        monitor30.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor30.metrics(iface37);
        monitor13.metrics(iface37);
        monitor0.metrics(iface37);
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor43.setInterval((int) (short) -1);
        monitor43.setInterval((int) 'a');
        monitor43.setInterval((int) ' ');
        monitor43.setStream("");
        monitor43.setWatch("hi!");
        monitor43.setComponent("");
        monitor43.setWatch("");
        org.apache.storm.utils.Monitor monitor58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor58.setInterval((int) (short) -1);
        monitor58.setInterval((int) 'a');
        monitor58.setStream("");
        monitor58.setWatch("");
        monitor58.setInterval((int) (byte) 1);
        monitor58.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface71 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor58.metrics(iface71);
        monitor43.metrics(iface71);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface71);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: component: hi! not found");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(iface37);
        org.junit.Assert.assertNotNull(monitor43);
        org.junit.Assert.assertNotNull(monitor58);
        org.junit.Assert.assertNotNull(iface71);
    }

    @Test
    public void test1557() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1557");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1558() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1558");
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
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1559() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1559");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1560() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1560");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval(100);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1561() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1561");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1562() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1562");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1563() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1563");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setTopology("");
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1564() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1564");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setWatch("");
        monitor13.setTopology("hi!");
        monitor13.setComponent("");
        monitor13.setComponent("");
        monitor13.setStream("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setInterval((int) (byte) -1);
        monitor32.setInterval((int) (byte) 10);
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor45.setInterval((int) (short) -1);
        monitor45.setInterval((int) 'a');
        monitor45.setInterval((int) ' ');
        monitor45.setStream("");
        monitor45.setWatch("hi!");
        monitor45.setComponent("");
        monitor45.setComponent("");
        monitor45.setWatch("");
        org.apache.storm.utils.Monitor monitor62 = new org.apache.storm.utils.Monitor();
        monitor62.setStream("hi!");
        monitor62.setTopology("hi!");
        monitor62.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface69 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor62.metrics(iface69);
        monitor45.metrics(iface69);
        monitor32.metrics(iface69);
        monitor13.metrics(iface69);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface69);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor45);
        org.junit.Assert.assertNotNull(iface69);
    }

    @Test
    public void test1565() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1565");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1566() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1566");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setTopology("");
        monitor11.setInterval(100);
        monitor11.setComponent("hi!");
        monitor11.setTopology("hi!");
        monitor11.setComponent("");
        monitor11.setInterval(100);
        monitor11.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setTopology("hi!");
        monitor30.setComponent("");
        monitor30.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor37 = new org.apache.storm.utils.Monitor();
        monitor37.setStream("hi!");
        monitor37.setTopology("hi!");
        monitor37.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor37.metrics(iface44);
        monitor30.metrics(iface44);
        monitor11.metrics(iface44);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface44);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: component: hi! not found");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(iface44);
    }

    @Test
    public void test1567() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1567");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1568() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1568");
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
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1569() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1569");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1570() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1570");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1571() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1571");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1572() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1572");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1573() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1573");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1574() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1574");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1575() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1575");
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
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass25 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass25);
    }

    @Test
    public void test1576() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1576");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setInterval((int) (short) 0);
        monitor15.setComponent("");
        monitor15.setStream("");
        monitor15.setInterval((int) '4');
        monitor15.setInterval((int) (short) 100);
        monitor15.setInterval(0);
        monitor15.setInterval((int) 'a');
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
        monitor15.metrics(iface66);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface66);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor38);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(iface66);
    }

    @Test
    public void test1577() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1577");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1578() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1578");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) ' ');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1579() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1579");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1580() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1580");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1581() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1581");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1582() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1582");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1583() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1583");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface23);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface23);
    }

    @Test
    public void test1584() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1584");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1585() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1585");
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
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1586() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1586");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1587() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1587");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
    }

    @Test
    public void test1588() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1588");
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
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1589() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1589");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setInterval((int) ' ');
        monitor11.setStream("");
        monitor11.setWatch("hi!");
        monitor11.setComponent("");
        monitor11.setStream("hi!");
        org.apache.storm.utils.Monitor monitor26 = new org.apache.storm.utils.Monitor();
        monitor26.setStream("hi!");
        monitor26.setTopology("hi!");
        monitor26.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor26.metrics(iface33);
        monitor26.setComponent("");
        org.apache.storm.utils.Monitor monitor37 = new org.apache.storm.utils.Monitor();
        monitor37.setStream("hi!");
        monitor37.setTopology("hi!");
        monitor37.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor37.metrics(iface44);
        monitor26.metrics(iface44);
        monitor11.metrics(iface44);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface44);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(iface33);
        org.junit.Assert.assertNotNull(iface44);
    }

    @Test
    public void test1590() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1590");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
    }

    @Test
    public void test1591() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1591");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1592() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1592");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setTopology("");
        monitor17.setComponent("hi!");
        monitor17.setStream("");
        monitor17.setComponent("");
        monitor17.setTopology("");
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor17.metrics(iface34);
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setInterval((int) ' ');
        monitor36.setComponent("");
        monitor36.setTopology("hi!");
        monitor36.setInterval(10);
        org.apache.storm.utils.Monitor monitor49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor49.setInterval((int) (short) -1);
        monitor49.setInterval((int) 'a');
        monitor49.setInterval((int) ' ');
        monitor49.setComponent("");
        monitor49.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor49.metrics(iface60);
        monitor36.metrics(iface60);
        monitor17.metrics(iface60);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface60);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(iface34);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(monitor49);
        org.junit.Assert.assertNotNull(iface60);
    }

    @Test
    public void test1593() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1593");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor15 = new org.apache.storm.utils.Monitor();
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor15.metrics(iface22);
        monitor15.setWatch("hi!");
        monitor15.setStream("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setInterval((int) ' ');
        monitor28.setComponent("");
        monitor28.setTopology("hi!");
        monitor28.setInterval(10);
        org.apache.storm.utils.Monitor monitor41 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor41.setInterval((int) (short) -1);
        monitor41.setInterval((int) 'a');
        monitor41.setInterval((int) ' ');
        monitor41.setComponent("");
        monitor41.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor41.metrics(iface52);
        monitor28.metrics(iface52);
        monitor15.metrics(iface52);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface52);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(monitor41);
        org.junit.Assert.assertNotNull(iface52);
    }

    @Test
    public void test1594() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1594");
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
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1595() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1595");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        org.apache.storm.generated.Nimbus.Iface iface17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface17);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface17);
    }

    @Test
    public void test1596() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1596");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1597() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1597");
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
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1598() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1598");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1599() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1599");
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
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1600() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1600");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1601() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1601");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1602() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1602");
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
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1603() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1603");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
    }

    @Test
    public void test1604() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1604");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) ' ');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1605() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1605");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval(10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1606() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1606");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1607() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1607");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1608() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1608");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1609() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1609");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) 'a');
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1610() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1610");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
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
        monitor13.setTopology("hi!");
        monitor13.setStream("hi!");
        org.apache.storm.utils.Monitor monitor42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor42.setInterval((int) (short) -1);
        monitor42.setInterval((int) 'a');
        monitor42.setInterval((int) ' ');
        monitor42.setComponent("");
        monitor42.setTopology("hi!");
        monitor42.setInterval(10);
        org.apache.storm.utils.Monitor monitor55 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor55.setInterval((int) (short) -1);
        monitor55.setInterval((int) 'a');
        monitor55.setInterval((int) ' ');
        monitor55.setComponent("");
        monitor55.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface66 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor55.metrics(iface66);
        monitor42.metrics(iface66);
        monitor13.metrics(iface66);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface66);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor42);
        org.junit.Assert.assertNotNull(monitor55);
        org.junit.Assert.assertNotNull(iface66);
    }

    @Test
    public void test1611() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1611");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1612() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1612");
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
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1613() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1613");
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
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1614() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1614");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1615() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1615");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1616() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1616");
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
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1617() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1617");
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
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass29 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass29);
    }

    @Test
    public void test1618() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1618");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
    }

    @Test
    public void test1619() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1619");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1620() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1620");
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
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor67 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor67.setInterval((int) (short) -1);
        monitor67.setInterval((int) 'a');
        monitor67.setStream("");
        monitor67.setWatch("");
        monitor67.setInterval((int) (byte) 1);
        monitor67.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface80 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor67.metrics(iface80);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface80);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(iface33);
        org.junit.Assert.assertNotNull(monitor37);
        org.junit.Assert.assertNotNull(monitor50);
        org.junit.Assert.assertNotNull(iface61);
        org.junit.Assert.assertNotNull(monitor67);
        org.junit.Assert.assertNotNull(iface80);
    }

    @Test
    public void test1621() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1621");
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
        monitor0.metrics(iface52);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface13);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface52);
    }

    @Test
    public void test1622() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1622");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1623() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1623");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1624() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1624");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) -1);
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
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface35);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface24);
        org.junit.Assert.assertNotNull(iface35);
    }

    @Test
    public void test1625() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1625");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval(1);
        monitor0.setStream("");
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1626() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1626");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface19);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface19);
    }

    @Test
    public void test1627() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1627");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1628() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1628");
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
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1629() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1629");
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
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1630() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1630");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1631() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1631");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1632() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1632");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1633() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1633");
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
        monitor0.setInterval((int) (short) 10);
        org.apache.storm.utils.Monitor monitor23 = new org.apache.storm.utils.Monitor();
        monitor23.setComponent("hi!");
        monitor23.setInterval((int) (byte) 10);
        monitor23.setInterval(100);
        monitor23.setWatch("hi!");
        monitor23.setComponent("");
        monitor23.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor36.setInterval((int) (short) -1);
        monitor36.setInterval((int) 'a');
        monitor36.setStream("");
        monitor36.setWatch("hi!");
        monitor36.setInterval((int) (short) 0);
        monitor36.setComponent("");
        monitor36.setStream("hi!");
        monitor36.setInterval((int) (byte) 1);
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
        monitor36.metrics(iface77);
        monitor23.metrics(iface77);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface77);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(monitor66);
        org.junit.Assert.assertNotNull(iface77);
    }

    @Test
    public void test1634() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1634");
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
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1635() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1635");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1636() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1636");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1637() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1637");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1638() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1638");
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
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1639() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1639");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor25 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor25.setInterval((int) (short) -1);
        monitor25.setInterval((int) 'a');
        monitor25.setInterval((int) ' ');
        monitor25.setStream("");
        monitor25.setWatch("hi!");
        monitor25.setComponent("");
        monitor25.setStream("hi!");
        org.apache.storm.utils.Monitor monitor40 = new org.apache.storm.utils.Monitor();
        monitor40.setStream("hi!");
        monitor40.setTopology("hi!");
        monitor40.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor40.metrics(iface47);
        monitor40.setComponent("");
        org.apache.storm.utils.Monitor monitor51 = new org.apache.storm.utils.Monitor();
        monitor51.setStream("hi!");
        monitor51.setTopology("hi!");
        monitor51.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor51.metrics(iface58);
        monitor40.metrics(iface58);
        monitor25.metrics(iface58);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface58);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor25);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(iface58);
    }

    @Test
    public void test1640() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1640");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1641() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1641");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1642() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1642");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface17);
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface17);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1643() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1643");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) -1);
        org.apache.storm.utils.Monitor monitor9 = new org.apache.storm.utils.Monitor();
        monitor9.setComponent("hi!");
        monitor9.setInterval((int) (byte) 10);
        monitor9.setInterval(100);
        monitor9.setWatch("hi!");
        monitor9.setComponent("");
        monitor9.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor22.setInterval((int) (short) -1);
        monitor22.setInterval((int) 'a');
        monitor22.setStream("");
        monitor22.setWatch("hi!");
        monitor22.setInterval((int) (short) 0);
        monitor22.setComponent("");
        monitor22.setStream("hi!");
        monitor22.setInterval((int) (byte) 1);
        org.apache.storm.utils.Monitor monitor39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor39.setInterval((int) (short) -1);
        monitor39.setInterval((int) 'a');
        monitor39.setInterval((int) ' ');
        monitor39.setComponent("");
        monitor39.setTopology("hi!");
        monitor39.setInterval(10);
        org.apache.storm.utils.Monitor monitor52 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor52.setInterval((int) (short) -1);
        monitor52.setInterval((int) 'a');
        monitor52.setInterval((int) ' ');
        monitor52.setComponent("");
        monitor52.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface63 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor52.metrics(iface63);
        monitor39.metrics(iface63);
        monitor22.metrics(iface63);
        monitor9.metrics(iface63);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface63);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor22);
        org.junit.Assert.assertNotNull(monitor39);
        org.junit.Assert.assertNotNull(monitor52);
        org.junit.Assert.assertNotNull(iface63);
    }

    @Test
    public void test1644() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1644");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 1);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1645() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1645");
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
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1646() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1646");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1647() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1647");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setInterval((int) (byte) 100);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1648() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1648");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setComponent("");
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
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor29);
        org.junit.Assert.assertNotNull(iface46);
    }

    @Test
    public void test1649() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1649");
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
        monitor0.setInterval((int) (byte) 0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1650() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1650");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1651() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1651");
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
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1652() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1652");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1653() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1653");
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
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1654() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1654");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setStream("");
        monitor11.setWatch("");
        monitor11.setInterval((int) ' ');
        monitor11.setStream("");
        monitor11.setWatch("");
        monitor11.setComponent("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setInterval((int) ' ');
        monitor28.setComponent("");
        monitor28.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor28.metrics(iface39);
        monitor11.metrics(iface39);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface39);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface39);
    }

    @Test
    public void test1655() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1655");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1656() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1656");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1657() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1657");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1658() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1658");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test1659() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1659");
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
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1660() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1660");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1661() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1661");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
    }

    @Test
    public void test1662() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1662");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("hi!");
        monitor0.setComponent("");
    }

    @Test
    public void test1663() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1663");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1664() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1664");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1665() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1665");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) -1);
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1666() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1666");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1667() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1667");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1668() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1668");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setTopology("");
        monitor17.setComponent("hi!");
        monitor17.setStream("");
        monitor17.setComponent("");
        monitor17.setTopology("");
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor17.metrics(iface34);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface34);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(iface34);
    }

    @Test
    public void test1669() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1669");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setStream("");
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
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface27);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(iface27);
    }

    @Test
    public void test1670() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1670");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1671() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1671");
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
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1672() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1672");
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
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor29 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor29.setTopology("hi!");
        monitor29.setComponent("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setTopology("");
        monitor34.setComponent("hi!");
        monitor34.setStream("");
        monitor34.setComponent("");
        monitor34.setTopology("");
        monitor34.setStream("");
        monitor34.setWatch("hi!");
        monitor34.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface51 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor34.metrics(iface51);
        monitor29.metrics(iface51);
        monitor0.metrics(iface51);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor29);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(iface51);
    }

    @Test
    public void test1673() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1673");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1674() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1674");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1675() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1675");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1676() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1676");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setComponent("hi!");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setTopology("");
        monitor11.setComponent("hi!");
        monitor11.setStream("");
        monitor11.setComponent("");
        monitor11.setTopology("");
        monitor11.setTopology("hi!");
        monitor11.setInterval((int) (short) 1);
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setInterval((int) ' ');
        monitor26.setStream("");
        monitor26.setWatch("hi!");
        monitor26.setComponent("");
        monitor26.setStream("hi!");
        org.apache.storm.utils.Monitor monitor41 = new org.apache.storm.utils.Monitor();
        monitor41.setStream("hi!");
        monitor41.setTopology("hi!");
        monitor41.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface48 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor41.metrics(iface48);
        monitor41.setComponent("");
        org.apache.storm.utils.Monitor monitor52 = new org.apache.storm.utils.Monitor();
        monitor52.setStream("hi!");
        monitor52.setTopology("hi!");
        monitor52.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface59 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor52.metrics(iface59);
        monitor41.metrics(iface59);
        monitor26.metrics(iface59);
        org.apache.storm.utils.Monitor monitor63 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor63.setInterval((int) (short) -1);
        monitor63.setInterval((int) 'a');
        monitor63.setInterval((int) ' ');
        monitor63.setComponent("");
        monitor63.setTopology("hi!");
        monitor63.setInterval(10);
        org.apache.storm.utils.Monitor monitor76 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor76.setInterval((int) (short) -1);
        monitor76.setInterval((int) 'a');
        monitor76.setInterval((int) ' ');
        monitor76.setComponent("");
        monitor76.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface87 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor76.metrics(iface87);
        monitor63.metrics(iface87);
        monitor26.metrics(iface87);
        monitor11.metrics(iface87);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface87);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface48);
        org.junit.Assert.assertNotNull(iface59);
        org.junit.Assert.assertNotNull(monitor63);
        org.junit.Assert.assertNotNull(monitor76);
        org.junit.Assert.assertNotNull(iface87);
    }

    @Test
    public void test1677() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1677");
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
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setTopology("");
        monitor21.setComponent("hi!");
        monitor21.setStream("");
        monitor21.setComponent("");
        monitor21.setTopology("");
        monitor21.setStream("");
        monitor21.setWatch("hi!");
        monitor21.setTopology("hi!");
        monitor21.setComponent("");
        org.apache.storm.utils.Monitor monitor40 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor40.setInterval((int) (short) -1);
        monitor40.setInterval((int) 'a');
        monitor40.setInterval((int) ' ');
        monitor40.setStream("");
        monitor40.setWatch("hi!");
        monitor40.setComponent("");
        monitor40.setWatch("");
        org.apache.storm.utils.Monitor monitor55 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor55.setInterval((int) (short) -1);
        monitor55.setInterval((int) 'a');
        monitor55.setStream("");
        monitor55.setWatch("");
        monitor55.setInterval((int) (byte) 1);
        monitor55.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface68 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor55.metrics(iface68);
        monitor40.metrics(iface68);
        monitor21.metrics(iface68);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface68);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(monitor40);
        org.junit.Assert.assertNotNull(monitor55);
        org.junit.Assert.assertNotNull(iface68);
    }

    @Test
    public void test1678() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1678");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1679() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1679");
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
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1680() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1680");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1681() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1681");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1682() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1682");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("");
        monitor15.setInterval((int) (byte) 1);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setStream("");
        monitor28.setWatch("");
        monitor28.setInterval((int) (byte) 1);
        monitor28.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface41 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor28.metrics(iface41);
        monitor15.metrics(iface41);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface41);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface41);
    }

    @Test
    public void test1683() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1683");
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
        org.apache.storm.utils.Monitor monitor25 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor25.setInterval((int) (short) -1);
        monitor25.setInterval((int) 'a');
        monitor25.setInterval((int) ' ');
        monitor25.setStream("");
        monitor25.setWatch("hi!");
        monitor25.setComponent("");
        monitor25.setStream("hi!");
        org.apache.storm.utils.Monitor monitor40 = new org.apache.storm.utils.Monitor();
        monitor40.setStream("hi!");
        monitor40.setTopology("hi!");
        monitor40.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor40.metrics(iface47);
        monitor40.setComponent("");
        org.apache.storm.utils.Monitor monitor51 = new org.apache.storm.utils.Monitor();
        monitor51.setStream("hi!");
        monitor51.setTopology("hi!");
        monitor51.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor51.metrics(iface58);
        monitor40.metrics(iface58);
        monitor25.metrics(iface58);
        org.apache.storm.utils.Monitor monitor62 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor62.setInterval((int) (short) -1);
        monitor62.setInterval((int) 'a');
        monitor62.setInterval((int) ' ');
        monitor62.setComponent("");
        monitor62.setTopology("hi!");
        monitor62.setInterval(10);
        org.apache.storm.utils.Monitor monitor75 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor75.setInterval((int) (short) -1);
        monitor75.setInterval((int) 'a');
        monitor75.setInterval((int) ' ');
        monitor75.setComponent("");
        monitor75.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface86 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor75.metrics(iface86);
        monitor62.metrics(iface86);
        monitor25.metrics(iface86);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface86);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor25);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(iface58);
        org.junit.Assert.assertNotNull(monitor62);
        org.junit.Assert.assertNotNull(monitor75);
        org.junit.Assert.assertNotNull(iface86);
    }

    @Test
    public void test1684() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1684");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1685() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1685");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setInterval((int) (short) 100);
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setStream("");
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setInterval(100);
        monitor13.setWatch("");
        monitor13.setTopology("");
        monitor13.setTopology("hi!");
        monitor13.setStream("hi!");
        monitor13.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setInterval((int) ' ');
        monitor32.setStream("");
        monitor32.setWatch("");
        monitor32.setComponent("");
        org.apache.storm.utils.Monitor monitor49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor49.setInterval((int) (short) -1);
        monitor49.setInterval((int) 'a');
        monitor49.setInterval((int) ' ');
        monitor49.setComponent("");
        monitor49.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor49.metrics(iface60);
        monitor32.metrics(iface60);
        monitor13.metrics(iface60);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface60);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor49);
        org.junit.Assert.assertNotNull(iface60);
    }

    @Test
    public void test1686() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1686");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        org.apache.storm.utils.Monitor monitor5 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor5.setInterval((int) (short) -1);
        monitor5.setInterval((int) 'a');
        monitor5.setStream("");
        monitor5.setWatch("");
        monitor5.setInterval((int) (byte) 1);
        monitor5.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor5.metrics(iface18);
        org.apache.storm.utils.Monitor monitor20 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor20.setInterval((int) (short) -1);
        monitor20.setInterval((int) 'a');
        monitor20.setInterval((int) ' ');
        monitor20.setInterval((int) (byte) -1);
        monitor20.setInterval((int) (byte) 10);
        monitor20.setComponent("");
        org.apache.storm.utils.Monitor monitor33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor33.setInterval((int) (short) -1);
        monitor33.setInterval((int) 'a');
        monitor33.setInterval((int) ' ');
        monitor33.setStream("");
        monitor33.setWatch("hi!");
        monitor33.setComponent("");
        monitor33.setComponent("");
        monitor33.setWatch("");
        org.apache.storm.utils.Monitor monitor50 = new org.apache.storm.utils.Monitor();
        monitor50.setStream("hi!");
        monitor50.setTopology("hi!");
        monitor50.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface57 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor50.metrics(iface57);
        monitor33.metrics(iface57);
        monitor20.metrics(iface57);
        monitor5.metrics(iface57);
        org.apache.storm.utils.Monitor monitor62 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor62.setInterval((int) (short) -1);
        monitor62.setInterval((int) 'a');
        monitor62.setInterval((int) ' ');
        monitor62.setStream("");
        monitor62.setWatch("hi!");
        monitor62.setComponent("");
        monitor62.setWatch("");
        org.apache.storm.utils.Monitor monitor77 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor77.setInterval((int) (short) -1);
        monitor77.setInterval((int) 'a');
        monitor77.setStream("");
        monitor77.setWatch("");
        monitor77.setInterval((int) (byte) 1);
        monitor77.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface90 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor77.metrics(iface90);
        monitor62.metrics(iface90);
        monitor5.metrics(iface90);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface90);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor5);
        org.junit.Assert.assertNotNull(iface18);
        org.junit.Assert.assertNotNull(monitor20);
        org.junit.Assert.assertNotNull(monitor33);
        org.junit.Assert.assertNotNull(iface57);
        org.junit.Assert.assertNotNull(monitor62);
        org.junit.Assert.assertNotNull(monitor77);
        org.junit.Assert.assertNotNull(iface90);
    }

    @Test
    public void test1687() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1687");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) '#');
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1688() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1688");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("");
    }

    @Test
    public void test1689() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1689");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1690() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1690");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1691() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1691");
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
        monitor0.setInterval((int) 'a');
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass29 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass29);
    }

    @Test
    public void test1692() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1692");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor7.setTopology("");
        monitor7.setComponent("hi!");
        monitor7.setStream("");
        monitor7.setComponent("");
        monitor7.setTopology("");
        monitor7.setStream("");
        monitor7.setWatch("hi!");
        monitor7.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor7.metrics(iface24);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface24);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor7);
        org.junit.Assert.assertNotNull(iface24);
    }

    @Test
    public void test1693() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1693");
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
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setInterval((int) (short) -1);
        monitor21.setInterval((int) 'a');
        monitor21.setStream("");
        monitor21.setWatch("hi!");
        monitor21.setInterval((int) (short) 0);
        monitor21.setComponent("");
        monitor21.setStream("");
        monitor21.setInterval((int) '4');
        monitor21.setInterval((int) (short) 100);
        monitor21.setInterval(0);
        monitor21.setInterval((int) 'a');
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setInterval((int) (short) -1);
        monitor44.setInterval((int) 'a');
        monitor44.setInterval((int) ' ');
        monitor44.setStream("");
        monitor44.setWatch("hi!");
        monitor44.setComponent("");
        monitor44.setWatch("");
        org.apache.storm.utils.Monitor monitor59 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor59.setInterval((int) (short) -1);
        monitor59.setInterval((int) 'a');
        monitor59.setStream("");
        monitor59.setWatch("");
        monitor59.setInterval((int) (byte) 1);
        monitor59.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor59.metrics(iface72);
        monitor44.metrics(iface72);
        monitor21.metrics(iface72);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface72);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(monitor59);
        org.junit.Assert.assertNotNull(iface72);
    }

    @Test
    public void test1694() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1694");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1695() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1695");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(10);
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setInterval((int) ' ');
        monitor13.setComponent("");
        monitor13.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor13.metrics(iface24);
        monitor0.metrics(iface24);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(iface24);
    }

    @Test
    public void test1696() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1696");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1697() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1697");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) '#');
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1698() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1698");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1699() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1699");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor9 = new org.apache.storm.utils.Monitor();
        monitor9.setStream("hi!");
        monitor9.setTopology("hi!");
        monitor9.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface16 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor9.metrics(iface16);
        monitor9.setWatch("hi!");
        monitor9.setStream("");
        monitor9.setStream("hi!");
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
        monitor9.metrics(iface77);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface77);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface16);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor53);
        org.junit.Assert.assertNotNull(monitor66);
        org.junit.Assert.assertNotNull(iface77);
    }

    @Test
    public void test1700() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1700");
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
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1701() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1701");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1702() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1702");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1703() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1703");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (short) 100);
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1704() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1704");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1705() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1705");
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
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setWatch("");
        monitor19.setStream("hi!");
        monitor19.setTopology("hi!");
        monitor19.setComponent("hi!");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setInterval((int) ' ');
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
        monitor51.setComponent("");
        monitor51.setTopology("hi!");
        monitor51.setComponent("hi!");
        monitor51.setComponent("");
        monitor51.setStream("");
        monitor51.setComponent("");
        monitor51.setWatch("");
        org.apache.storm.utils.Monitor monitor72 = new org.apache.storm.utils.Monitor();
        monitor72.setStream("hi!");
        monitor72.setTopology("hi!");
        monitor72.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface79 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor72.metrics(iface79);
        monitor72.setComponent("");
        org.apache.storm.utils.Monitor monitor83 = new org.apache.storm.utils.Monitor();
        monitor83.setStream("hi!");
        monitor83.setTopology("hi!");
        monitor83.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface90 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor83.metrics(iface90);
        monitor72.metrics(iface90);
        monitor51.metrics(iface90);
        monitor36.metrics(iface90);
        monitor19.metrics(iface90);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface90);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface49);
        org.junit.Assert.assertNotNull(monitor51);
        org.junit.Assert.assertNotNull(iface79);
        org.junit.Assert.assertNotNull(iface90);
    }

    @Test
    public void test1706() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1706");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1707() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1707");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1708() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1708");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setInterval(1);
        monitor0.setStream("");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1709() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1709");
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
        org.apache.storm.utils.Monitor monitor25 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor25.setInterval((int) (short) -1);
        monitor25.setInterval((int) 'a');
        monitor25.setInterval((int) ' ');
        monitor25.setComponent("");
        monitor25.setTopology("hi!");
        monitor25.setComponent("hi!");
        monitor25.setComponent("");
        monitor25.setStream("");
        monitor25.setComponent("");
        monitor25.setWatch("");
        org.apache.storm.utils.Monitor monitor46 = new org.apache.storm.utils.Monitor();
        monitor46.setStream("hi!");
        monitor46.setTopology("hi!");
        monitor46.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface53 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor46.metrics(iface53);
        monitor46.setComponent("");
        org.apache.storm.utils.Monitor monitor57 = new org.apache.storm.utils.Monitor();
        monitor57.setStream("hi!");
        monitor57.setTopology("hi!");
        monitor57.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface64 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor57.metrics(iface64);
        monitor46.metrics(iface64);
        monitor25.metrics(iface64);
        monitor0.metrics(iface64);
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor25);
        org.junit.Assert.assertNotNull(iface53);
        org.junit.Assert.assertNotNull(iface64);
    }

    @Test
    public void test1710() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1710");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1711() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1711");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1712() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1712");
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
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1713() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1713");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor19 = new org.apache.storm.utils.Monitor();
        monitor19.setStream("hi!");
        monitor19.setTopology("hi!");
        monitor19.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor19.metrics(iface26);
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setStream("");
        monitor32.setWatch("hi!");
        monitor32.setComponent("");
        monitor32.setStream("hi!");
        org.apache.storm.utils.Monitor monitor47 = new org.apache.storm.utils.Monitor();
        monitor47.setStream("hi!");
        monitor47.setTopology("hi!");
        monitor47.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor47.metrics(iface54);
        monitor47.setComponent("");
        org.apache.storm.utils.Monitor monitor58 = new org.apache.storm.utils.Monitor();
        monitor58.setStream("hi!");
        monitor58.setTopology("hi!");
        monitor58.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface65 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor58.metrics(iface65);
        monitor47.metrics(iface65);
        monitor32.metrics(iface65);
        org.apache.storm.utils.Monitor monitor69 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor69.setInterval((int) (short) -1);
        monitor69.setInterval((int) 'a');
        monitor69.setInterval((int) ' ');
        monitor69.setComponent("");
        monitor69.setTopology("hi!");
        monitor69.setInterval(10);
        org.apache.storm.utils.Monitor monitor82 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor82.setInterval((int) (short) -1);
        monitor82.setInterval((int) 'a');
        monitor82.setInterval((int) ' ');
        monitor82.setComponent("");
        monitor82.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface93 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor82.metrics(iface93);
        monitor69.metrics(iface93);
        monitor32.metrics(iface93);
        monitor19.metrics(iface93);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface93);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface26);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface54);
        org.junit.Assert.assertNotNull(iface65);
        org.junit.Assert.assertNotNull(monitor69);
        org.junit.Assert.assertNotNull(monitor82);
        org.junit.Assert.assertNotNull(iface93);
    }

    @Test
    public void test1714() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1714");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1715() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1715");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1716() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1716");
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
        monitor0.setInterval(1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1717() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1717");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1718() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1718");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1719() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1719");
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
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1720() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1720");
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
        java.lang.Class<?> wildcardClass37 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(iface33);
        org.junit.Assert.assertNotNull(wildcardClass37);
    }

    @Test
    public void test1721() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1721");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1722() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1722");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor7 = new org.apache.storm.utils.Monitor();
        monitor7.setStream("hi!");
        monitor7.setTopology("hi!");
        monitor7.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface14 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor7.metrics(iface14);
        monitor0.metrics(iface14);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface14);
    }

    @Test
    public void test1723() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1723");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1724() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1724");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((-1));
        java.lang.Class<?> wildcardClass11 = monitor0.getClass();
        org.junit.Assert.assertNotNull(wildcardClass11);
    }

    @Test
    public void test1725() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1725");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1726() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1726");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1727() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1727");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1728() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1728");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1729() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1729");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1730() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1730");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1731() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1731");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setInterval(100);
        monitor0.setInterval(0);
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setTopology("");
        monitor13.setComponent("hi!");
        monitor13.setStream("");
        monitor13.setComponent("");
        monitor13.setTopology("");
        monitor13.setStream("");
        monitor13.setWatch("hi!");
        monitor13.setTopology("hi!");
        monitor13.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setStream("");
        monitor32.setWatch("hi!");
        monitor32.setComponent("");
        monitor32.setWatch("");
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setInterval((int) (short) -1);
        monitor47.setInterval((int) 'a');
        monitor47.setStream("");
        monitor47.setWatch("");
        monitor47.setInterval((int) (byte) 1);
        monitor47.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor47.metrics(iface60);
        monitor32.metrics(iface60);
        monitor13.metrics(iface60);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface60);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(iface60);
    }

    @Test
    public void test1732() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1732");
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
        org.apache.storm.utils.Monitor monitor19 = new org.apache.storm.utils.Monitor();
        monitor19.setStream("hi!");
        monitor19.setTopology("hi!");
        monitor19.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor19.metrics(iface26);
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setStream("");
        monitor32.setWatch("hi!");
        monitor32.setComponent("");
        monitor32.setStream("hi!");
        org.apache.storm.utils.Monitor monitor47 = new org.apache.storm.utils.Monitor();
        monitor47.setStream("hi!");
        monitor47.setTopology("hi!");
        monitor47.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface54 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor47.metrics(iface54);
        monitor47.setComponent("");
        org.apache.storm.utils.Monitor monitor58 = new org.apache.storm.utils.Monitor();
        monitor58.setStream("hi!");
        monitor58.setTopology("hi!");
        monitor58.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface65 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor58.metrics(iface65);
        monitor47.metrics(iface65);
        monitor32.metrics(iface65);
        org.apache.storm.utils.Monitor monitor69 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor69.setInterval((int) (short) -1);
        monitor69.setInterval((int) 'a');
        monitor69.setInterval((int) ' ');
        monitor69.setComponent("");
        monitor69.setTopology("hi!");
        monitor69.setInterval(10);
        org.apache.storm.utils.Monitor monitor82 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor82.setInterval((int) (short) -1);
        monitor82.setInterval((int) 'a');
        monitor82.setInterval((int) ' ');
        monitor82.setComponent("");
        monitor82.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface93 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor82.metrics(iface93);
        monitor69.metrics(iface93);
        monitor32.metrics(iface93);
        monitor19.metrics(iface93);
        monitor0.metrics(iface93);
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface26);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface54);
        org.junit.Assert.assertNotNull(iface65);
        org.junit.Assert.assertNotNull(monitor69);
        org.junit.Assert.assertNotNull(monitor82);
        org.junit.Assert.assertNotNull(iface93);
    }

    @Test
    public void test1733() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1733");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setTopology("hi!");
        monitor11.setComponent("");
        monitor11.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor18 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor18.setTopology("hi!");
        monitor18.setComponent("");
        org.apache.storm.utils.Monitor monitor23 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor23.setTopology("");
        monitor23.setComponent("hi!");
        monitor23.setStream("");
        monitor23.setComponent("");
        monitor23.setTopology("");
        monitor23.setStream("");
        monitor23.setWatch("hi!");
        monitor23.setTopology("hi!");
        org.apache.storm.generated.Nimbus.Iface iface40 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor23.metrics(iface40);
        monitor18.metrics(iface40);
        monitor11.metrics(iface40);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface40);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor18);
        org.junit.Assert.assertNotNull(monitor23);
        org.junit.Assert.assertNotNull(iface40);
    }

    @Test
    public void test1734() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1734");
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
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1735() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1735");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1736() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1736");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setInterval((int) ' ');
        monitor19.setStream("");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setComponent("");
        monitor19.setWatch("");
        org.apache.storm.utils.Monitor monitor36 = new org.apache.storm.utils.Monitor();
        monitor36.setStream("hi!");
        monitor36.setTopology("hi!");
        monitor36.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor36.metrics(iface43);
        monitor19.metrics(iface43);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface43);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(iface43);
    }

    @Test
    public void test1737() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1737");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1738() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1738");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1739() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1739");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1740() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1740");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1741() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1741");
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
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1742() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1742");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test1743() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1743");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setTopology("");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1744() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1744");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test1745() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1745");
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
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface11);
    }

    @Test
    public void test1746() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1746");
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
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1747() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1747");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1748() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1748");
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
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1749() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1749");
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
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1750() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1750");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1751() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1751");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        org.apache.storm.utils.Monitor monitor9 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor9.setInterval((int) (short) -1);
        monitor9.setInterval((int) 'a');
        monitor9.setStream("");
        monitor9.setWatch("");
        monitor9.setInterval((int) (byte) 1);
        monitor9.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor9.metrics(iface22);
        org.apache.storm.utils.Monitor monitor24 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor24.setInterval((int) (short) -1);
        monitor24.setInterval((int) 'a');
        monitor24.setInterval((int) ' ');
        monitor24.setInterval((int) (byte) -1);
        monitor24.setInterval((int) (byte) 10);
        monitor24.setComponent("");
        org.apache.storm.utils.Monitor monitor37 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor37.setInterval((int) (short) -1);
        monitor37.setInterval((int) 'a');
        monitor37.setInterval((int) ' ');
        monitor37.setStream("");
        monitor37.setWatch("hi!");
        monitor37.setComponent("");
        monitor37.setComponent("");
        monitor37.setWatch("");
        org.apache.storm.utils.Monitor monitor54 = new org.apache.storm.utils.Monitor();
        monitor54.setStream("hi!");
        monitor54.setTopology("hi!");
        monitor54.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor54.metrics(iface61);
        monitor37.metrics(iface61);
        monitor24.metrics(iface61);
        monitor9.metrics(iface61);
        org.apache.storm.utils.Monitor monitor66 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor66.setInterval((int) (short) -1);
        monitor66.setInterval((int) 'a');
        monitor66.setInterval((int) ' ');
        monitor66.setStream("");
        monitor66.setWatch("hi!");
        monitor66.setComponent("");
        monitor66.setWatch("");
        org.apache.storm.utils.Monitor monitor81 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor81.setInterval((int) (short) -1);
        monitor81.setInterval((int) 'a');
        monitor81.setStream("");
        monitor81.setWatch("");
        monitor81.setInterval((int) (byte) 1);
        monitor81.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface94 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor81.metrics(iface94);
        monitor66.metrics(iface94);
        monitor9.metrics(iface94);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface94);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor9);
        org.junit.Assert.assertNotNull(iface22);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor37);
        org.junit.Assert.assertNotNull(iface61);
        org.junit.Assert.assertNotNull(monitor66);
        org.junit.Assert.assertNotNull(monitor81);
        org.junit.Assert.assertNotNull(iface94);
    }

    @Test
    public void test1752() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1752");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1753() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1753");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1754() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1754");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1755() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1755");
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
        monitor0.setInterval(0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1756() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1756");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1757() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1757");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1758() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1758");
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
        monitor0.setInterval((int) (byte) 1);
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface11);
    }

    @Test
    public void test1759() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1759");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1760() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1760");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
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
    public void test1761() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1761");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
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
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor24);
        org.junit.Assert.assertNotNull(monitor29);
        org.junit.Assert.assertNotNull(iface46);
    }

    @Test
    public void test1762() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1762");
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
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1763() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1763");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1764() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1764");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1765() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1765");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1766() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1766");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1767() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1767");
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
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1768() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1768");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1769() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1769");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 100);
        org.apache.storm.utils.Monitor monitor7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor7.setInterval((int) (short) -1);
        monitor7.setInterval((int) 'a');
        monitor7.setStream("");
        monitor7.setWatch("");
        monitor7.setInterval((int) (byte) 1);
        monitor7.setComponent("");
        org.apache.storm.utils.Monitor monitor20 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor20.setInterval((int) (short) -1);
        monitor20.setInterval((int) 'a');
        monitor20.setStream("");
        monitor20.setWatch("");
        monitor20.setInterval((int) (byte) 1);
        monitor20.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface33 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor20.metrics(iface33);
        monitor7.metrics(iface33);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface33);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor7);
        org.junit.Assert.assertNotNull(monitor20);
        org.junit.Assert.assertNotNull(iface33);
    }

    @Test
    public void test1770() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1770");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1771() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1771");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setInterval(0);
        monitor0.setWatch("hi!");
    }

    @Test
    public void test1772() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1772");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1773() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1773");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1774() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1774");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1775() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1775");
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
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setInterval((int) 'a');
        monitor19.setInterval((int) ' ');
        monitor19.setInterval((int) (byte) -1);
        monitor19.setInterval((int) (byte) 10);
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setInterval((int) (short) -1);
        monitor32.setInterval((int) 'a');
        monitor32.setInterval((int) ' ');
        monitor32.setStream("");
        monitor32.setWatch("hi!");
        monitor32.setComponent("");
        monitor32.setComponent("");
        monitor32.setWatch("");
        org.apache.storm.utils.Monitor monitor49 = new org.apache.storm.utils.Monitor();
        monitor49.setStream("hi!");
        monitor49.setTopology("hi!");
        monitor49.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface56 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor49.metrics(iface56);
        monitor32.metrics(iface56);
        monitor19.metrics(iface56);
        monitor0.metrics(iface56);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface56);
    }

    @Test
    public void test1776() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1776");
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
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1777() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1777");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1778() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1778");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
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
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface40);
    }

    @Test
    public void test1779() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1779");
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
        monitor0.setInterval((int) (byte) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1780() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1780");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
    }

    @Test
    public void test1781() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1781");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1782() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1782");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1783() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1783");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval(1);
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1784() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1784");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setInterval(10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1785() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1785");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1786() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1786");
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
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1787() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1787");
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
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1788() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1788");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setTopology("");
        monitor15.setTopology("hi!");
        monitor15.setWatch("");
        monitor15.setTopology("hi!");
        monitor15.setComponent("");
        monitor15.setComponent("");
        monitor15.setStream("");
        org.apache.storm.utils.Monitor monitor34 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor34.setInterval((int) (short) -1);
        monitor34.setInterval((int) 'a');
        monitor34.setInterval((int) ' ');
        monitor34.setInterval((int) (byte) -1);
        monitor34.setInterval((int) (byte) 10);
        monitor34.setComponent("");
        org.apache.storm.utils.Monitor monitor47 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor47.setInterval((int) (short) -1);
        monitor47.setInterval((int) 'a');
        monitor47.setInterval((int) ' ');
        monitor47.setStream("");
        monitor47.setWatch("hi!");
        monitor47.setComponent("");
        monitor47.setComponent("");
        monitor47.setWatch("");
        org.apache.storm.utils.Monitor monitor64 = new org.apache.storm.utils.Monitor();
        monitor64.setStream("hi!");
        monitor64.setTopology("hi!");
        monitor64.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface71 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor64.metrics(iface71);
        monitor47.metrics(iface71);
        monitor34.metrics(iface71);
        monitor15.metrics(iface71);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface71);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor34);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(iface71);
    }

    @Test
    public void test1789() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1789");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) '#');
        monitor0.setWatch("");
    }

    @Test
    public void test1790() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1790");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1791() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1791");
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
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1792() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1792");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1793() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1793");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1794() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1794");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("hi!");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1795() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1795");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setInterval(10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1796() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1796");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface19);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface19);
    }

    @Test
    public void test1797() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1797");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1798() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1798");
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
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1799() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1799");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setStream("");
        monitor11.setWatch("hi!");
        monitor11.setInterval((int) (short) 0);
        monitor11.setComponent("");
        monitor11.setStream("");
        monitor11.setInterval((int) '4');
        monitor11.setStream("");
        monitor11.setWatch("hi!");
        monitor11.setComponent("");
        monitor11.setStream("hi!");
        monitor11.setTopology("hi!");
        monitor11.setWatch("");
        monitor11.setInterval((int) (byte) 100);
        monitor11.setWatch("");
        org.apache.storm.utils.Monitor monitor44 = new org.apache.storm.utils.Monitor();
        monitor44.setStream("hi!");
        monitor44.setTopology("hi!");
        monitor44.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface51 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor44.metrics(iface51);
        monitor44.setComponent("");
        org.apache.storm.utils.Monitor monitor55 = new org.apache.storm.utils.Monitor();
        monitor55.setStream("hi!");
        monitor55.setTopology("hi!");
        monitor55.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface62 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor55.metrics(iface62);
        monitor44.metrics(iface62);
        monitor11.metrics(iface62);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface62);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(iface51);
        org.junit.Assert.assertNotNull(iface62);
    }

    @Test
    public void test1800() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1800");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1801() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1801");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1802() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1802");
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
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1803() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1803");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test1804() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1804");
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
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1805() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1805");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
    }

    @Test
    public void test1806() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1806");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
        monitor0.setInterval((int) '4');
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1807() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1807");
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
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1808() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1808");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1809() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1809");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1810() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1810");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1811() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1811");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1812() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1812");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 0);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1813() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1813");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1814() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1814");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval(100);
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1815() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1815");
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
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1816() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1816");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(10);
        org.apache.storm.generated.Nimbus.Iface iface17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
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
    public void test1817() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1817");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1818() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1818");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setInterval((int) (short) 100);
        monitor0.setInterval(1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1819() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1819");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1820() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1820");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass19 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass19);
    }

    @Test
    public void test1821() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1821");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1822() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1822");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 10);
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1823() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1823");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1824() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1824");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 0);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1825() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1825");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test1826() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1826");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1827() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1827");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor21 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor21.setInterval((int) (short) -1);
        monitor21.setInterval((int) 'a');
        monitor21.setInterval((int) ' ');
        monitor21.setStream("");
        monitor21.setWatch("hi!");
        monitor21.setComponent("");
        monitor21.setComponent("");
        monitor21.setWatch("");
        org.apache.storm.utils.Monitor monitor38 = new org.apache.storm.utils.Monitor();
        monitor38.setStream("hi!");
        monitor38.setTopology("hi!");
        monitor38.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor38.metrics(iface45);
        monitor21.metrics(iface45);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface45);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor21);
        org.junit.Assert.assertNotNull(iface45);
    }

    @Test
    public void test1828() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1828");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
    }

    @Test
    public void test1829() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1829");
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
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1830() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1830");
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
        monitor0.metrics(iface52);
        org.apache.storm.utils.Monitor monitor57 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor57.setInterval((int) (short) -1);
        monitor57.setInterval((int) 'a');
        monitor57.setInterval((int) ' ');
        monitor57.setStream("");
        monitor57.setWatch("hi!");
        monitor57.setComponent("");
        monitor57.setWatch("");
        org.apache.storm.utils.Monitor monitor72 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor72.setInterval((int) (short) -1);
        monitor72.setInterval((int) 'a');
        monitor72.setStream("");
        monitor72.setWatch("");
        monitor72.setInterval((int) (byte) 1);
        monitor72.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface85 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor72.metrics(iface85);
        monitor57.metrics(iface85);
        monitor0.metrics(iface85);
        java.lang.Class<?> wildcardClass89 = iface85.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface13);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface52);
        org.junit.Assert.assertNotNull(monitor57);
        org.junit.Assert.assertNotNull(monitor72);
        org.junit.Assert.assertNotNull(iface85);
        org.junit.Assert.assertNotNull(wildcardClass89);
    }

    @Test
    public void test1831() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1831");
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
        java.lang.Class<?> wildcardClass51 = iface47.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface47);
        org.junit.Assert.assertNotNull(wildcardClass51);
    }

    @Test
    public void test1832() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1832");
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
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1833() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1833");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1834() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1834");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1835() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1835");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        org.apache.storm.generated.Nimbus.Iface iface13 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface13);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1836() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1836");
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
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1837() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1837");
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
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1838() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1838");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setInterval((-1));
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1839() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1839");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1840() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1840");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1841() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1841");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1842() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1842");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1843() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1843");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1844() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1844");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (short) -1);
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1845() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1845");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1846() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1846");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test1847() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1847");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval(1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1848() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1848");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1849() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1849");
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
        java.lang.Class<?> wildcardClass21 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass21);
    }

    @Test
    public void test1850() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1850");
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
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface13);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(iface43);
        org.junit.Assert.assertNotNull(iface54);
    }

    @Test
    public void test1851() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1851");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 10);
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setInterval((int) ' ');
        monitor13.setComponent("");
        monitor13.setTopology("");
        monitor13.setStream("");
        monitor13.setStream("hi!");
        monitor13.setWatch("hi!");
        monitor13.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor32 = new org.apache.storm.utils.Monitor();
        monitor32.setStream("hi!");
        monitor32.setTopology("hi!");
        monitor32.setStream("hi!");
        monitor32.setStream("");
        monitor32.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor43.setInterval((int) (short) -1);
        monitor43.setInterval((int) 'a');
        monitor43.setInterval((int) ' ');
        monitor43.setStream("");
        monitor43.setWatch("hi!");
        monitor43.setComponent("");
        monitor43.setWatch("");
        org.apache.storm.utils.Monitor monitor58 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor58.setInterval((int) (short) -1);
        monitor58.setInterval((int) 'a');
        monitor58.setStream("");
        monitor58.setWatch("");
        monitor58.setInterval((int) (byte) 1);
        monitor58.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface71 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor58.metrics(iface71);
        monitor43.metrics(iface71);
        monitor43.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface76 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor43.metrics(iface76);
        monitor32.metrics(iface76);
        monitor13.metrics(iface76);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface76);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: component: comp-1 not found");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(monitor43);
        org.junit.Assert.assertNotNull(monitor58);
        org.junit.Assert.assertNotNull(iface71);
        org.junit.Assert.assertNotNull(iface76);
    }

    @Test
    public void test1852() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1852");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        org.apache.storm.generated.Nimbus.Iface iface13 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface13);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1853() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1853");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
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
        monitor0.metrics(iface44);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(iface39);
        org.junit.Assert.assertNotNull(iface44);
    }

    @Test
    public void test1854() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1854");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (short) 1);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1855() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1855");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1856() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1856");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor7 = new org.apache.storm.utils.Monitor();
        monitor7.setStream("hi!");
        monitor7.setTopology("hi!");
        monitor7.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface14 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor7.metrics(iface14);
        monitor0.metrics(iface14);
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface14);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1857() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1857");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setStream("");
        monitor19.setTopology("");
        monitor19.setTopology("hi!");
        monitor19.setInterval(100);
        monitor19.setStream("");
        monitor19.setComponent("");
        org.apache.storm.utils.Monitor monitor32 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor32.setTopology("hi!");
        monitor32.setComponent("");
        monitor32.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor39 = new org.apache.storm.utils.Monitor();
        monitor39.setStream("hi!");
        monitor39.setTopology("hi!");
        monitor39.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface46 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor39.metrics(iface46);
        monitor32.metrics(iface46);
        monitor19.metrics(iface46);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface46);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface46);
    }

    @Test
    public void test1858() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1858");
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
        monitor0.setInterval((int) (byte) 0);
        monitor0.setInterval(10);
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1859() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1859");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1860() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1860");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1861() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1861");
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
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1862() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1862");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 1);
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setInterval((int) ' ');
        monitor17.setComponent("");
        monitor17.setTopology("hi!");
        monitor17.setInterval(10);
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setInterval((int) (short) -1);
        monitor30.setInterval((int) 'a');
        monitor30.setInterval((int) ' ');
        monitor30.setComponent("");
        monitor30.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface41 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor30.metrics(iface41);
        monitor17.metrics(iface41);
        monitor0.metrics(iface41);
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass51 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(iface41);
        org.junit.Assert.assertNotNull(wildcardClass51);
    }

    @Test
    public void test1863() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1863");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1864() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1864");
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
        monitor0.setInterval((int) (short) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1865() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1865");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1866() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1866");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor9 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor9.setStream("");
        monitor9.setTopology("");
        monitor9.setTopology("hi!");
        monitor9.setInterval(100);
        monitor9.setStream("");
        monitor9.setComponent("");
        org.apache.storm.utils.Monitor monitor22 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor22.setTopology("hi!");
        monitor22.setComponent("");
        monitor22.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor29 = new org.apache.storm.utils.Monitor();
        monitor29.setStream("hi!");
        monitor29.setTopology("hi!");
        monitor29.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface36 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor29.metrics(iface36);
        monitor22.metrics(iface36);
        monitor9.metrics(iface36);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface36);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream: hi! not found");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor9);
        org.junit.Assert.assertNotNull(monitor22);
        org.junit.Assert.assertNotNull(iface36);
    }

    @Test
    public void test1867() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1867");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1868() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1868");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1869() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1869");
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
        org.apache.storm.utils.Monitor monitor19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor19.setInterval((int) (short) -1);
        monitor19.setWatch("");
        monitor19.setStream("hi!");
        monitor19.setTopology("hi!");
        monitor19.setComponent("hi!");
        monitor19.setWatch("hi!");
        monitor19.setComponent("");
        monitor19.setInterval((int) ' ');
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
        monitor51.setComponent("");
        monitor51.setTopology("hi!");
        monitor51.setComponent("hi!");
        monitor51.setComponent("");
        monitor51.setStream("");
        monitor51.setComponent("");
        monitor51.setWatch("");
        org.apache.storm.utils.Monitor monitor72 = new org.apache.storm.utils.Monitor();
        monitor72.setStream("hi!");
        monitor72.setTopology("hi!");
        monitor72.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface79 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor72.metrics(iface79);
        monitor72.setComponent("");
        org.apache.storm.utils.Monitor monitor83 = new org.apache.storm.utils.Monitor();
        monitor83.setStream("hi!");
        monitor83.setTopology("hi!");
        monitor83.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface90 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor83.metrics(iface90);
        monitor72.metrics(iface90);
        monitor51.metrics(iface90);
        monitor36.metrics(iface90);
        monitor19.metrics(iface90);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface90);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor19);
        org.junit.Assert.assertNotNull(monitor36);
        org.junit.Assert.assertNotNull(iface49);
        org.junit.Assert.assertNotNull(monitor51);
        org.junit.Assert.assertNotNull(iface79);
        org.junit.Assert.assertNotNull(iface90);
    }

    @Test
    public void test1870() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1870");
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
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) '#');
        org.apache.storm.utils.Monitor monitor31 = new org.apache.storm.utils.Monitor();
        monitor31.setComponent("hi!");
        monitor31.setInterval((int) (byte) 10);
        monitor31.setInterval(100);
        monitor31.setWatch("hi!");
        monitor31.setComponent("");
        monitor31.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setInterval((int) (short) -1);
        monitor44.setInterval((int) 'a');
        monitor44.setStream("");
        monitor44.setWatch("hi!");
        monitor44.setInterval((int) (short) 0);
        monitor44.setComponent("");
        monitor44.setStream("hi!");
        monitor44.setInterval((int) (byte) 1);
        org.apache.storm.utils.Monitor monitor61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor61.setInterval((int) (short) -1);
        monitor61.setInterval((int) 'a');
        monitor61.setInterval((int) ' ');
        monitor61.setComponent("");
        monitor61.setTopology("hi!");
        monitor61.setInterval(10);
        org.apache.storm.utils.Monitor monitor74 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor74.setInterval((int) (short) -1);
        monitor74.setInterval((int) 'a');
        monitor74.setInterval((int) ' ');
        monitor74.setComponent("");
        monitor74.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface85 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor74.metrics(iface85);
        monitor61.metrics(iface85);
        monitor44.metrics(iface85);
        monitor31.metrics(iface85);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface85);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(monitor61);
        org.junit.Assert.assertNotNull(monitor74);
        org.junit.Assert.assertNotNull(iface85);
    }

    @Test
    public void test1871() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1871");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
    }

    @Test
    public void test1872() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1872");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1873() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1873");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1874() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1874");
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
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1875() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1875");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (short) 100);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1876() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1876");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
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
        monitor15.setComponent("");
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setInterval((int) (short) -1);
        monitor44.setInterval((int) 'a');
        monitor44.setInterval((int) ' ');
        monitor44.setComponent("");
        monitor44.setTopology("hi!");
        monitor44.setInterval(10);
        org.apache.storm.utils.Monitor monitor57 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor57.setInterval((int) (short) -1);
        monitor57.setInterval((int) 'a');
        monitor57.setInterval((int) ' ');
        monitor57.setComponent("");
        monitor57.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface68 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor57.metrics(iface68);
        monitor44.metrics(iface68);
        monitor15.metrics(iface68);
        monitor0.metrics(iface68);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(iface7);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(monitor57);
        org.junit.Assert.assertNotNull(iface68);
    }

    @Test
    public void test1877() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1877");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 100);
        monitor0.setWatch("hi!");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1878() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1878");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface7 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor0.metrics(iface7);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(iface7);
    }

    @Test
    public void test1879() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1879");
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
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1880() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1880");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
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
        monitor15.setComponent("");
        monitor15.setStream("hi!");
        monitor15.setTopology("hi!");
        monitor15.setStream("hi!");
        org.apache.storm.utils.Monitor monitor44 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor44.setInterval((int) (short) -1);
        monitor44.setInterval((int) 'a');
        monitor44.setInterval((int) ' ');
        monitor44.setComponent("");
        monitor44.setTopology("hi!");
        monitor44.setInterval(10);
        org.apache.storm.utils.Monitor monitor57 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor57.setInterval((int) (short) -1);
        monitor57.setInterval((int) 'a');
        monitor57.setInterval((int) ' ');
        monitor57.setComponent("");
        monitor57.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface68 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor57.metrics(iface68);
        monitor44.metrics(iface68);
        monitor15.metrics(iface68);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface68);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor44);
        org.junit.Assert.assertNotNull(monitor57);
        org.junit.Assert.assertNotNull(iface68);
    }

    @Test
    public void test1881() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1881");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1882() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1882");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1883() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1883");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setInterval(10);
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1884() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1884");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1885() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1885");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setStream("");
        monitor17.setWatch("");
        monitor17.setInterval((int) (byte) 1);
        monitor17.setComponent("");
        org.apache.storm.utils.Monitor monitor30 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor30.setInterval((int) (short) -1);
        monitor30.setInterval((int) 'a');
        monitor30.setStream("");
        monitor30.setWatch("");
        monitor30.setInterval((int) (byte) 1);
        monitor30.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface43 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor30.metrics(iface43);
        monitor17.metrics(iface43);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface43);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(iface43);
    }

    @Test
    public void test1886() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1886");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
    }

    @Test
    public void test1887() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1887");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) '#');
    }

    @Test
    public void test1888() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1888");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setInterval((int) (short) -1);
        monitor11.setInterval((int) 'a');
        monitor11.setStream("");
        monitor11.setWatch("");
        monitor11.setInterval((int) ' ');
        monitor11.setStream("");
        monitor11.setWatch("");
        monitor11.setComponent("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setInterval((int) ' ');
        monitor28.setComponent("");
        monitor28.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor28.metrics(iface39);
        monitor11.metrics(iface39);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface39);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface39);
    }

    @Test
    public void test1889() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1889");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1890() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1890");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass13 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass13);
    }

    @Test
    public void test1891() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1891");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1892() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1892");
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
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.apache.storm.generated.Nimbus.Iface iface23 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface23);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1893() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1893");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1894() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1894");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setInterval(10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1895() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1895");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1896() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1896");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1897() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1897");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1898() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1898");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1899() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1899");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1900() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1900");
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
        monitor0.setInterval(10);
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1901() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1901");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1902() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1902");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1903() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1903");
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
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1904() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1904");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1905() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1905");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setInterval(1);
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
        monitor17.metrics(iface63);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface63);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(monitor30);
        org.junit.Assert.assertNotNull(iface52);
        org.junit.Assert.assertNotNull(iface63);
    }

    @Test
    public void test1906() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1906");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1907() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1907");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1908() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1908");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 0);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) '#');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1909() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1909");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("");
    }

    @Test
    public void test1910() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1910");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1911() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1911");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 10);
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1912() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1912");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1913() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1913");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1914() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1914");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setWatch("");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
    }

    @Test
    public void test1915() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1915");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1916() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1916");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1917() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1917");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
    }

    @Test
    public void test1918() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1918");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setTopology("");
    }

    @Test
    public void test1919() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1919");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setInterval((-1));
        monitor0.setWatch("hi!");
        monitor0.setInterval(100);
        monitor0.setWatch("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1920() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1920");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setInterval((int) ' ');
        monitor15.setComponent("");
        monitor15.setTopology("");
        monitor15.setStream("");
        monitor15.setStream("hi!");
        monitor15.setWatch("hi!");
        monitor15.setTopology("hi!");
        org.apache.storm.utils.Monitor monitor34 = new org.apache.storm.utils.Monitor();
        monitor34.setStream("hi!");
        monitor34.setTopology("hi!");
        monitor34.setStream("hi!");
        monitor34.setStream("");
        monitor34.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor45 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor45.setInterval((int) (short) -1);
        monitor45.setInterval((int) 'a');
        monitor45.setInterval((int) ' ');
        monitor45.setStream("");
        monitor45.setWatch("hi!");
        monitor45.setComponent("");
        monitor45.setWatch("");
        org.apache.storm.utils.Monitor monitor60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor60.setInterval((int) (short) -1);
        monitor60.setInterval((int) 'a');
        monitor60.setStream("");
        monitor60.setWatch("");
        monitor60.setInterval((int) (byte) 1);
        monitor60.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface73 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor60.metrics(iface73);
        monitor45.metrics(iface73);
        monitor45.setWatch("hi!");
        org.apache.storm.generated.Nimbus.Iface iface78 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor45.metrics(iface78);
        monitor34.metrics(iface78);
        monitor15.metrics(iface78);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface78);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor15);
        org.junit.Assert.assertNotNull(monitor45);
        org.junit.Assert.assertNotNull(monitor60);
        org.junit.Assert.assertNotNull(iface73);
        org.junit.Assert.assertNotNull(iface78);
    }

    @Test
    public void test1921() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1921");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1922() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1922");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) '4');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1923() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1923");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setInterval((int) 'a');
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1924() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1924");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1925() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1925");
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
        monitor0.setComponent("");
        monitor0.setWatch("");
        java.lang.Class<?> wildcardClass27 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass27);
    }

    @Test
    public void test1926() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1926");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("");
    }

    @Test
    public void test1927() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1927");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setInterval(10);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1928() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1928");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setWatch("");
        monitor0.setInterval(0);
        monitor0.setInterval((int) (short) 0);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1929() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1929");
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
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface24);
    }

    @Test
    public void test1930() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1930");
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
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1931() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1931");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1932() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1932");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        monitor0.setInterval((int) 'a');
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
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface84);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor32);
        org.junit.Assert.assertNotNull(iface45);
        org.junit.Assert.assertNotNull(monitor47);
        org.junit.Assert.assertNotNull(monitor60);
        org.junit.Assert.assertNotNull(iface84);
    }

    @Test
    public void test1933() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1933");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1934() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1934");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setInterval(0);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1935() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1935");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1936() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1936");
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
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setWatch("");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1937() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1937");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setInterval((int) (short) 10);
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1938() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1938");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
    }

    @Test
    public void test1939() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1939");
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
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1940() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1940");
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
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1941() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1941");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval(1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1942() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1942");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1943() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1943");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setTopology("");
        org.apache.storm.utils.Monitor monitor17 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor17.setInterval((int) (short) -1);
        monitor17.setInterval((int) 'a');
        monitor17.setInterval((int) ' ');
        monitor17.setStream("");
        monitor17.setWatch("hi!");
        monitor17.setComponent("");
        monitor17.setWatch("");
        monitor17.setComponent("");
        org.apache.storm.utils.Monitor monitor34 = new org.apache.storm.utils.Monitor();
        monitor34.setStream("hi!");
        monitor34.setTopology("hi!");
        monitor34.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface41 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor34.metrics(iface41);
        monitor17.metrics(iface41);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface41);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor17);
        org.junit.Assert.assertNotNull(iface41);
    }

    @Test
    public void test1944() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1944");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("");
    }

    @Test
    public void test1945() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1945");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("");
        org.apache.storm.utils.Monitor monitor13 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor13.setInterval((int) (short) -1);
        monitor13.setInterval((int) 'a');
        monitor13.setStream("");
        monitor13.setWatch("");
        monitor13.setInterval((int) (byte) 1);
        monitor13.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor13.metrics(iface26);
        monitor0.metrics(iface26);
        org.apache.storm.utils.Monitor monitor29 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor29.setInterval((int) (short) -1);
        monitor29.setInterval((int) 'a');
        monitor29.setStream("");
        monitor29.setWatch("");
        monitor29.setInterval((int) (byte) 1);
        monitor29.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor29.metrics(iface42);
        monitor0.metrics(iface42);
        java.lang.Class<?> wildcardClass45 = iface42.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor13);
        org.junit.Assert.assertNotNull(iface26);
        org.junit.Assert.assertNotNull(monitor29);
        org.junit.Assert.assertNotNull(iface42);
        org.junit.Assert.assertNotNull(wildcardClass45);
    }

    @Test
    public void test1946() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1946");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        org.apache.storm.utils.Monitor monitor13 = new org.apache.storm.utils.Monitor();
        monitor13.setStream("hi!");
        monitor13.setTopology("hi!");
        monitor13.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface20 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor13.metrics(iface20);
        monitor13.setWatch("hi!");
        monitor13.setStream("");
        org.apache.storm.utils.Monitor monitor26 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor26.setInterval((int) (short) -1);
        monitor26.setInterval((int) 'a');
        monitor26.setInterval((int) ' ');
        monitor26.setComponent("");
        monitor26.setTopology("hi!");
        monitor26.setInterval(10);
        org.apache.storm.utils.Monitor monitor39 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor39.setInterval((int) (short) -1);
        monitor39.setInterval((int) 'a');
        monitor39.setInterval((int) ' ');
        monitor39.setComponent("");
        monitor39.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbus();
        monitor39.metrics(iface50);
        monitor26.metrics(iface50);
        monitor13.metrics(iface50);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface50);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface20);
        org.junit.Assert.assertNotNull(monitor26);
        org.junit.Assert.assertNotNull(monitor39);
        org.junit.Assert.assertNotNull(iface50);
    }

    @Test
    public void test1947() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1947");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setTopology("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1948() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1948");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
    }

    @Test
    public void test1949() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1949");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval((int) (byte) -1);
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1950() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1950");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setWatch("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1951() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1951");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface19);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: watch item must either be transferred or emitted");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface19);
    }

    @Test
    public void test1952() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1952");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
    }

    @Test
    public void test1953() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1953");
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
        monitor0.setInterval((int) (short) -1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1954() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1954");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1955() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1955");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval(1);
        monitor0.setStream("hi!");
        monitor0.setInterval((int) (byte) 0);
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1956() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1956");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setTopology("");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1957() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1957");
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
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1958() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1958");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(10);
    }

    @Test
    public void test1959() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1959");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface15);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface15);
    }

    @Test
    public void test1960() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1960");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) '4');
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1961() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1961");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(1);
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1962() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1962");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setInterval((int) '4');
        monitor0.setTopology("");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval((int) '#');
    }

    @Test
    public void test1963() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1963");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 10);
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
    }

    @Test
    public void test1964() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1964");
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
        org.apache.storm.generated.Nimbus.Iface iface19 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface19);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(iface19);
    }

    @Test
    public void test1965() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1965");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1966() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1966");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("hi!");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((-1));
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1967() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1967");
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
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1968() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1968");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        monitor0.setTopology("");
        monitor0.setStream("hi!");
        org.apache.storm.utils.Monitor monitor27 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor27.setInterval((int) (short) -1);
        monitor27.setInterval((int) 'a');
        monitor27.setInterval((int) ' ');
        monitor27.setStream("");
        monitor27.setWatch("hi!");
        monitor27.setComponent("");
        monitor27.setStream("hi!");
        org.apache.storm.utils.Monitor monitor42 = new org.apache.storm.utils.Monitor();
        monitor42.setStream("hi!");
        monitor42.setTopology("hi!");
        monitor42.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface49 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor42.metrics(iface49);
        monitor42.setComponent("");
        org.apache.storm.utils.Monitor monitor53 = new org.apache.storm.utils.Monitor();
        monitor53.setStream("hi!");
        monitor53.setTopology("hi!");
        monitor53.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface60 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor53.metrics(iface60);
        monitor42.metrics(iface60);
        monitor27.metrics(iface60);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface60);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(monitor27);
        org.junit.Assert.assertNotNull(iface49);
        org.junit.Assert.assertNotNull(iface60);
    }

    @Test
    public void test1969() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1969");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1970() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1970");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass15 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass15);
    }

    @Test
    public void test1971() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1971");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) 100);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1972() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1972");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (byte) 1);
        monitor0.setComponent("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1973() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1973");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setStream("hi!");
    }

    @Test
    public void test1974() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1974");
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
        monitor0.setStream("");
        java.lang.Class<?> wildcardClass23 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass23);
    }

    @Test
    public void test1975() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1975");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1976() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1976");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("hi!");
        monitor0.setInterval(0);
        monitor0.setInterval(100);
        monitor0.setInterval(0);
        monitor0.setWatch("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1977() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1977");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setWatch("hi!");
        monitor0.setInterval(10);
        monitor0.setWatch("");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1978() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1978");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setStream("");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1979() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1979");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setInterval((int) ' ');
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass17 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass17);
    }

    @Test
    public void test1980() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1980");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setInterval((int) (byte) 10);
    }

    @Test
    public void test1981() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1981");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setInterval(100);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setInterval((int) (byte) 100);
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
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface91);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: stream name must be something");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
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
    public void test1982() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1982");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (byte) 100);
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1983() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1983");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setWatch("");
        monitor0.setStream("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("hi!");
        monitor0.setWatch("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1984() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1984");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setWatch("");
        monitor0.setInterval(1);
        monitor0.setWatch("");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1985() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1985");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("");
        monitor0.setStream("hi!");
        monitor0.setInterval(0);
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval((int) '#');
    }

    @Test
    public void test1986() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1986");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("");
        monitor0.setTopology("");
        monitor0.setInterval(0);
        monitor0.setWatch("");
        monitor0.setInterval((int) (short) 1);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1987() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1987");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setInterval(100);
        monitor0.setWatch("hi!");
        monitor0.setStream("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1988() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1988");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setStream("");
        monitor0.setTopology("");
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("");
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
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: topology name must be something");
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
    public void test1989() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1989");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setStream("");
        monitor0.setInterval(0);
        org.apache.storm.utils.Monitor monitor15 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor15.setInterval((int) (short) -1);
        monitor15.setInterval((int) 'a');
        monitor15.setStream("");
        monitor15.setWatch("hi!");
        monitor15.setInterval(1);
        monitor15.setComponent("");
        org.apache.storm.utils.Monitor monitor28 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor28.setInterval((int) (short) -1);
        monitor28.setInterval((int) 'a');
        monitor28.setInterval((int) ' ');
        monitor28.setStream("");
        monitor28.setWatch("hi!");
        monitor28.setComponent("");
        monitor28.setStream("hi!");
        org.apache.storm.utils.Monitor monitor43 = new org.apache.storm.utils.Monitor();
        monitor43.setStream("hi!");
        monitor43.setTopology("hi!");
        monitor43.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface50 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor43.metrics(iface50);
        monitor43.setComponent("");
        org.apache.storm.utils.Monitor monitor54 = new org.apache.storm.utils.Monitor();
        monitor54.setStream("hi!");
        monitor54.setTopology("hi!");
        monitor54.setStream("hi!");
        org.apache.storm.generated.Nimbus.Iface iface61 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusIncompleteMetrics();
        monitor54.metrics(iface61);
        monitor43.metrics(iface61);
        monitor28.metrics(iface61);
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
        org.junit.Assert.assertNotNull(monitor28);
        org.junit.Assert.assertNotNull(iface50);
        org.junit.Assert.assertNotNull(iface61);
    }

    @Test
    public void test1990() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1990");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setComponent("");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1991() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1991");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setComponent("");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setTopology("hi!");
        monitor0.setTopology("");
        monitor0.setStream("");
        monitor0.setInterval((int) (short) 10);
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1992() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1992");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("");
        monitor0.setComponent("hi!");
        monitor0.setStream("");
        monitor0.setInterval((int) (byte) -1);
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        monitor0.setWatch("hi!");
        monitor0.setWatch("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1993() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1993");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setTopology("hi!");
        monitor0.setInterval(10);
        monitor0.setInterval((int) (short) 1);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1994() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1994");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setWatch("");
        monitor0.setInterval(0);
        monitor0.setTopology("");
    }

    @Test
    public void test1995() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1995");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setStream("");
        monitor0.setWatch("hi!");
        monitor0.setInterval((int) (short) 0);
        monitor0.setComponent("");
        monitor0.setStream("");
        monitor0.setInterval((int) '4');
        org.apache.storm.generated.Nimbus.Iface iface17 = null;
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface17);
            org.junit.Assert.fail("Expected exception of type java.lang.NullPointerException; message: Cannot invoke \"org.apache.storm.generated.Nimbus$Iface.getTopologyInfoByNameWithOpts(String, org.apache.storm.generated.GetInfoOptions)\" because \"client\" is null");
        } catch (java.lang.NullPointerException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1996() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1996");
        org.apache.storm.utils.Monitor monitor0 = new org.apache.storm.utils.Monitor();
        monitor0.setStream("hi!");
        monitor0.setComponent("");
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) (short) 0);
        monitor0.setStream("");
        org.apache.storm.utils.Monitor monitor11 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor11.setStream("");
        monitor11.setTopology("");
        monitor11.setTopology("hi!");
        monitor11.setTopology("");
        monitor11.setStream("");
        monitor11.setComponent("hi!");
        monitor11.setWatch("");
        monitor11.setWatch("");
        monitor11.setStream("");
        monitor11.setInterval(10);
        monitor11.setComponent("");
        monitor11.setInterval((int) 'a');
        monitor11.setWatch("hi!");
        monitor11.setTopology("hi!");
        monitor11.setComponent("");
        org.apache.storm.utils.Monitor monitor42 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor42.setInterval((int) (short) -1);
        monitor42.setInterval((int) 'a');
        monitor42.setStream("");
        monitor42.setWatch("");
        monitor42.setInterval((int) (byte) 1);
        monitor42.setComponent("");
        org.apache.storm.generated.Nimbus.Iface iface55 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMockNimbusOtherComponents();
        monitor42.metrics(iface55);
        monitor11.metrics(iface55);
        // The following exception was thrown during execution in test generation
        try {
            monitor0.metrics(iface55);
            org.junit.Assert.fail("Expected exception of type java.lang.IllegalArgumentException; message: poll interval must be positive");
        } catch (java.lang.IllegalArgumentException e) {
            // Expected exception.
        }
        org.junit.Assert.assertNotNull(monitor11);
        org.junit.Assert.assertNotNull(monitor42);
        org.junit.Assert.assertNotNull(iface55);
    }

    @Test
    public void test1997() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1997");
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
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1998() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1998");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval(100);
        monitor0.setComponent("hi!");
        monitor0.setInterval((int) (short) 10);
        monitor0.setTopology("");
        org.junit.Assert.assertNotNull(monitor0);
    }

    @Test
    public void test1999() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test1999");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setTopology("hi!");
        monitor0.setComponent("");
        monitor0.setTopology("hi!");
        monitor0.setWatch("hi!");
        java.lang.Class<?> wildcardClass9 = monitor0.getClass();
        org.junit.Assert.assertNotNull(monitor0);
        org.junit.Assert.assertNotNull(wildcardClass9);
    }

    @Test
    public void test2000() throws Throwable {
        if (debug)
            System.out.format("%n%s%n", "RegressionTest3.test2000");
        org.apache.storm.utils.Monitor monitor0 = org.apache.storm.utils.staticmocking.RandoopMonitorHelper.createMonitor();
        monitor0.setInterval((int) (short) -1);
        monitor0.setInterval((int) 'a');
        monitor0.setTopology("");
        monitor0.setInterval((int) '4');
        monitor0.setTopology("hi!");
        monitor0.setInterval((-1));
        monitor0.setStream("");
        monitor0.setInterval((int) ' ');
        monitor0.setStream("hi!");
        monitor0.setStream("hi!");
        org.junit.Assert.assertNotNull(monitor0);
    }
}


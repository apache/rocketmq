/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.rocketmq.logging;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import org.apache.rocketmq.logging.bridge.LoggerAdapter;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Level;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Logger;
import org.apache.rocketmq.logging.ch.qos.logback.classic.spi.ILoggingEvent;
import org.apache.rocketmq.logging.ch.qos.logback.classic.spi.ThrowableProxy;
import org.apache.rocketmq.logging.ch.qos.logback.core.read.ListAppender;
import org.apache.rocketmq.logging.org.slf4j.helpers.SubstituteLogger;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.IMarkerFactory;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;
import org.slf4j.helpers.BasicMarkerFactory;
import org.slf4j.spi.MDCAdapter;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class LoggingBridgeTest {
    private final org.slf4j.Logger log = LoggerFactory.getLogger(getClass());
    private final Logger isolated = (Logger) org.apache.rocketmq.logging.org.slf4j.LoggerFactory.getLogger(getClass());
    private final ListAppender<ILoggingEvent> events = new ListAppender<ILoggingEvent>() {
        @Override
        protected void append(ILoggingEvent event) {
            // Caller data is only available while the logging call is on the stack.
            event.getCallerData();
            super.append(event);
        }
    };
    private final Marker marker = MarkerFactory.getDetachedMarker("request");
    private final Throwable cause = new IllegalStateException("closed");
    private final Level previousLevel = isolated.getLevel();
    private final boolean previousAdditive = isolated.isAdditive();

    @Before
    public void captureEvents() {
        events.start();
        isolated.addAppender(events);
        isolated.setAdditive(false);
        isolated.setLevel(Level.TRACE);
    }

    @After
    public void restoreLogger() {
        isolated.detachAppender(events);
        isolated.setLevel(previousLevel);
        isolated.setAdditive(previousAdditive);
        events.stop();
    }

    @Test
    public void followsChangesToTheIsolatedLoggerLevel() {
        assertEquals(isolated.getName(), log.getName());
        for (Level level : new Level[] {Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN, Level.ERROR, Level.OFF}) {
            isolated.setLevel(level);
            assertEquals(isolated.isTraceEnabled(), log.isTraceEnabled());
            assertEquals(isolated.isTraceEnabled(), log.isTraceEnabled(marker));
            assertEquals(isolated.isDebugEnabled(), log.isDebugEnabled());
            assertEquals(isolated.isDebugEnabled(), log.isDebugEnabled(marker));
            assertEquals(isolated.isInfoEnabled(), log.isInfoEnabled());
            assertEquals(isolated.isInfoEnabled(), log.isInfoEnabled(marker));
            assertEquals(isolated.isWarnEnabled(), log.isWarnEnabled());
            assertEquals(isolated.isWarnEnabled(), log.isWarnEnabled(marker));
            assertEquals(isolated.isErrorEnabled(), log.isErrorEnabled());
            assertEquals(isolated.isErrorEnabled(), log.isErrorEnabled(marker));
        }
        log.error(marker, "disabled");
        assertTrue(events.list.isEmpty());
    }

    @Test
    public void forwardsLevelsAndArgumentsFromTheApplicationCallSite() {
        log.trace("plain");
        log.debug("one {}", 1);
        log.info("two {} {}", 1, 2);
        log.warn("three {} {} {}", 1, 2, 3);
        log.error(marker, "failed", cause);

        assertEquals(5, events.list.size());
        assertEvent(0, Level.TRACE, "plain");
        assertEvent(1, Level.DEBUG, "one 1");
        assertEvent(2, Level.INFO, "two 1 2");
        assertEvent(3, Level.WARN, "three 1 2 3");
        ILoggingEvent error = assertEvent(4, Level.ERROR, "failed");
        assertEquals("request", error.getMarkerList().get(0).getName());
        assertSame(cause, ((ThrowableProxy) error.getThrowableProxy()).getThrowable());
    }

    private ILoggingEvent assertEvent(int index, Level level, String message) {
        ILoggingEvent event = events.list.get(index);
        assertEquals(level, event.getLevel());
        assertEquals(message, event.getFormattedMessage());
        assertEquals(getClass().getName(), event.getCallerData()[0].getClassName());
        return event;
    }

    @Test
    public void preservesFluentEventFieldsAndCaller() {
        log.atInfo().addMarker(marker).addMarker(MarkerFactory.getDetachedMarker("audit"))
            .addKeyValue("id", 7).setCause(cause).log("request {}", 42);
        ILoggingEvent event = assertEvent(0, Level.INFO, "request 42");
        assertEquals("request", event.getMarkerList().get(0).getName());
        assertEquals("audit", event.getMarkerList().get(1).getName());
        assertEquals("id", event.getKeyValuePairs().get(0).key);
        assertEquals(7, event.getKeyValuePairs().get(0).value);
        assertSame(cause, ((ThrowableProxy) event.getThrowableProxy()).getThrowable());
        log.atDebug().log("plain");
        assertEvent(1, Level.DEBUG, "plain");
    }

    @Test
    public void supportsDelegatesWithoutLocationOrEventInterfaces() {
        SubstituteLogger substitute = new SubstituteLogger("substitute", new ArrayDeque<>(), false);
        substitute.setDelegate(isolated);
        LoggerAdapter adapter = new LoggerAdapter(substitute);
        adapter.info("plain");
        adapter.warn(marker, "retry {}", 2);
        adapter.atInfo().addMarker(marker).addKeyValue("id", 7).log("request {}", 42);

        assertEquals("plain", events.list.get(0).getFormattedMessage());
        assertEquals("retry 2", events.list.get(1).getFormattedMessage());
        assertEquals("request", events.list.get(1).getMarkerList().get(0).getName());
        assertEquals("request 42", events.list.get(2).getFormattedMessage());
        assertEquals(7, events.list.get(2).getKeyValuePairs().get(0).value);
        adapter.atInfo().log("no fields");
        assertEquals("no fields", events.list.get(3).getFormattedMessage());
    }

    @Test
    public void preservesForeignMarkerReferencesAndTrailingCause() {
        IMarkerFactory foreign = new BasicMarkerFactory();
        Marker audit = foreign.getMarker("audit");
        audit.add(foreign.getMarker("security"));
        log.warn(audit, "request {} failed", 42, cause);
        ILoggingEvent event = events.list.get(0);
        assertEquals("request 42 failed", event.getFormattedMessage());
        assertEquals("closed", event.getThrowableProxy().getMessage());
        assertTrue(event.getMarkerList().get(0).contains("security"));
        log.info((Marker) null, "unmarked");
        assertNull(events.list.get(1).getMarkerList());
    }

    @Test
    public void markerReferencesFollowFactoryLifecycle() {
        IMarkerFactory factory = MarkerFactory.getIMarkerFactory();
        Marker audit = factory.getMarker("bridge-audit");
        try {
            assertTrue(factory.exists(audit.getName()));
            marker.add(audit);
            assertTrue(marker.hasReferences());
            assertTrue(marker.hasChildren());
            assertTrue(marker.contains(audit));
            assertTrue(marker.contains(audit.getName()));
            assertTrue(marker.toString().contains(audit.getName()));
            Iterator<Marker> references = marker.iterator();
            assertTrue(references.hasNext());
            Marker reference = references.next();
            assertEquals(audit, reference);
            assertNotEquals(marker, reference);
            assertNotEquals(audit, audit.getName());
            assertEquals(audit.hashCode(), reference.hashCode());
            assertFalse(references.hasNext());
            assertTrue(marker.remove(reference));
            assertFalse(marker.hasReferences());
        } finally {
            factory.detachMarker(audit.getName());
        }
        assertFalse(factory.exists(audit.getName()));
    }

    @Test
    public void sharesMdcStateAndCopiesSnapshots() {
        Map<String, String> previous = MDC.getCopyOfContextMap();
        try {
            MDC.setContextMap(Collections.singletonMap("request", "first"));
            Map<String, String> snapshot = MDC.getCopyOfContextMap();
            MDC.put("request", "second");
            assertEquals("first", snapshot.get("request"));
            assertEquals("second", org.apache.rocketmq.logging.org.slf4j.MDC.get("request"));
            MDC.remove("request");
            assertNull(MDC.get("request"));
            MDC.setContextMap(snapshot);
            assertEquals("first", MDC.get("request"));
            MDC.clear();
            assertNull(org.apache.rocketmq.logging.org.slf4j.MDC.get("request"));
        } finally {
            MDC.setContextMap(previous);
        }
    }

    @Test
    public void sharesNestedMdcValuesWithIsolatedLogger() {
        MDCAdapter adapter = MDC.getMDCAdapter();
        String key = "bridge-stack";
        try {
            adapter.pushByKey(key, "outer");
            org.apache.rocketmq.logging.org.slf4j.MDC.pushByKey(key, "inner");
            assertEquals("inner", adapter.getCopyOfDequeByKey(key).pop());
            assertEquals("inner", adapter.popByKey(key));
            assertEquals("outer", org.apache.rocketmq.logging.org.slf4j.MDC.popByKey(key));
            adapter.pushByKey(key, "discard");
            adapter.clearDequeByKey(key);
            assertTrue(adapter.getCopyOfDequeByKey(key).isEmpty());
        } finally {
            adapter.clearDequeByKey(key);
        }
    }
}

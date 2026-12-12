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

import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Level;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Logger;
import org.apache.rocketmq.logging.ch.qos.logback.classic.spi.ILoggingEvent;
import org.apache.rocketmq.logging.ch.qos.logback.core.read.ListAppender;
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
import static org.junit.Assert.assertTrue;

public class LoggingBridgeTest {
    private final org.slf4j.Logger log = LoggerFactory.getLogger(getClass());
    private final Logger isolated = (Logger) org.apache.rocketmq.logging.org.slf4j.LoggerFactory.getLogger(getClass());
    private final ListAppender<ILoggingEvent> events = new ListAppender<>();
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
    public void forwardsTraceEvents() {
        log.trace("plain");
        log.trace("{}", 1);
        log.trace("{} {}", 1, 2);
        log.trace("{} {} {}", 1, 2, 3);
        log.trace("failed", cause);
        log.trace(marker, "plain");
        log.trace(marker, "{}", 1);
        log.trace(marker, "{} {}", 1, 2);
        log.trace(marker, "{} {} {}", 1, 2, 3);
        log.trace(marker, "failed", cause);
        assertEvents(Level.TRACE);
    }

    @Test
    public void forwardsDebugEvents() {
        log.debug("plain");
        log.debug("{}", 1);
        log.debug("{} {}", 1, 2);
        log.debug("{} {} {}", 1, 2, 3);
        log.debug("failed", cause);
        log.debug(marker, "plain");
        log.debug(marker, "{}", 1);
        log.debug(marker, "{} {}", 1, 2);
        log.debug(marker, "{} {} {}", 1, 2, 3);
        log.debug(marker, "failed", cause);
        assertEvents(Level.DEBUG);
    }

    @Test
    public void forwardsInfoEvents() {
        log.info("plain");
        log.info("{}", 1);
        log.info("{} {}", 1, 2);
        log.info("{} {} {}", 1, 2, 3);
        log.info("failed", cause);
        log.info(marker, "plain");
        log.info(marker, "{}", 1);
        log.info(marker, "{} {}", 1, 2);
        log.info(marker, "{} {} {}", 1, 2, 3);
        log.info(marker, "failed", cause);
        assertEvents(Level.INFO);
    }

    @Test
    public void forwardsWarnEvents() {
        log.warn("plain");
        log.warn("{}", 1);
        log.warn("{} {}", 1, 2);
        log.warn("{} {} {}", 1, 2, 3);
        log.warn("failed", cause);
        log.warn(marker, "plain");
        log.warn(marker, "{}", 1);
        log.warn(marker, "{} {}", 1, 2);
        log.warn(marker, "{} {} {}", 1, 2, 3);
        log.warn(marker, "failed", cause);
        assertEvents(Level.WARN);
    }

    @Test
    public void forwardsErrorEvents() {
        log.error("plain");
        log.error("{}", 1);
        log.error("{} {}", 1, 2);
        log.error("{} {} {}", 1, 2, 3);
        log.error("failed", cause);
        log.error(marker, "plain");
        log.error(marker, "{}", 1);
        log.error(marker, "{} {}", 1, 2);
        log.error(marker, "{} {} {}", 1, 2, 3);
        log.error(marker, "failed", cause);
        assertEvents(Level.ERROR);
    }

    private void assertEvents(Level level) {
        String[] messages = {"plain", "1", "1 2", "1 2 3", "failed"};
        assertEquals(2 * messages.length, events.list.size());
        for (int i = 0; i < messages.length; i++) {
            ILoggingEvent plain = events.list.get(i);
            ILoggingEvent marked = events.list.get(i + messages.length);
            assertEquals(level, plain.getLevel());
            assertEquals(level, marked.getLevel());
            assertEquals(messages[i], plain.getFormattedMessage());
            assertEquals(messages[i], marked.getFormattedMessage());
            assertNull(plain.getMarkerList());
            assertEquals(marker.getName(), marked.getMarkerList().get(0).getName());
            if (i == messages.length - 1) {
                assertEquals(cause.getMessage(), plain.getThrowableProxy().getMessage());
                assertEquals(cause.getMessage(), marked.getThrowableProxy().getMessage());
            } else {
                assertNull(plain.getThrowableProxy());
                assertNull(marked.getThrowableProxy());
            }
        }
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

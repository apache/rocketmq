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

import org.apache.rocketmq.logging.ch.qos.logback.classic.Level;
import org.apache.rocketmq.logging.ch.qos.logback.classic.Logger;
import org.apache.rocketmq.logging.ch.qos.logback.classic.spi.ILoggingEvent;
import org.apache.rocketmq.logging.ch.qos.logback.core.read.ListAppender;
import org.junit.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.slf4j.Marker;
import org.slf4j.MarkerFactory;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class LoggingBridgeTest {
    @Test
    public void forwardsMarkedEventsWithTheirArgumentsAndCause() {
        String name = getClass().getName();
        Logger isolated = (Logger) org.apache.rocketmq.logging.org.slf4j.LoggerFactory.getLogger(name);
        ListAppender<ILoggingEvent> events = new ListAppender<>();
        events.start();
        isolated.addAppender(events);
        try {
            Marker marker = MarkerFactory.getDetachedMarker("request");
            marker.add(MarkerFactory.getMarker("audit"));
            LoggerFactory.getLogger(name).warn(marker, "request {} failed", 42, new IllegalStateException("closed"));
            assertEquals(1, events.list.size());
            ILoggingEvent event = events.list.get(0);
            assertEquals("request 42 failed", event.getFormattedMessage());
            assertEquals("closed", event.getThrowableProxy().getMessage());
            assertTrue(event.getMarkerList().get(0).contains("audit"));
            assertEquals(MarkerFactory.getMarker("audit"), marker.iterator().next());
        } finally {
            isolated.detachAppender(events);
            events.stop();
        }
    }

    @Test
    public void standardApiUsesTheRocketMqLoggerAndMdc() {
        String name = getClass().getName();
        Logger isolated = (Logger) org.apache.rocketmq.logging.org.slf4j.LoggerFactory.getLogger(name);
        org.slf4j.Logger standard = LoggerFactory.getLogger(name);
        Level previous = isolated.getLevel();
        try {
            isolated.setLevel(Level.WARN);
            assertFalse(standard.isInfoEnabled());
            assertTrue(standard.isWarnEnabled());
            isolated.setLevel(Level.INFO);
            assertTrue(standard.isInfoEnabled());
            MDC.put("bridge-test", "value");
            assertEquals("value", org.apache.rocketmq.logging.org.slf4j.MDC.get("bridge-test"));
        } finally {
            isolated.setLevel(previous);
            MDC.remove("bridge-test");
        }
    }
}

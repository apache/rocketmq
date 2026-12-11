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
import org.junit.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class LoggingBridgeTest {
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

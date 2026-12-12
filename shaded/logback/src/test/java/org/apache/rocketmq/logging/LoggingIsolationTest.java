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

import io.github.aliyunmq.logback.extensions.CustomConsoleAppender;
import io.github.aliyunmq.logback.extensions.ProcessIdConverter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Collections;
import org.apache.rocketmq.logging.ch.qos.logback.classic.LoggerContext;
import org.apache.rocketmq.logging.ch.qos.logback.core.encoder.EchoEncoder;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class LoggingIsolationTest {
    @Test
    public void isolatedApiIsPresentOnlyOnce() throws IOException {
        String resource = "org/apache/rocketmq/logging/org/slf4j/LoggerFactory.class";
        assertEquals(1, Collections.list(getClass().getClassLoader().getResources(resource)).size());
    }

    @Test
    public void consoleOutputRespectsTheEnableFlag() {
        String key = CustomConsoleAppender.ENABLE_CONSOLE_APPENDER_KEY;
        String previous = System.getProperty(key);
        try {
            for (boolean enabled : new boolean[] {false, true}) {
                System.setProperty(key, Boolean.toString(enabled));
                CustomConsoleAppender<String> appender = new CustomConsoleAppender<>();
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                appender.setEncoder(new EchoEncoder<>());
                appender.start();
                try {
                    appender.setOutputStream(output);
                    appender.doAppend("probe");
                    boolean expected = enabled || Boolean.parseBoolean(System.getenv(key));
                    assertEquals(expected, appender.isEnabled());
                    assertEquals(expected ? "probe" : "", output.toString().trim());
                } finally {
                    appender.stop();
                }
            }
        } finally {
            if (previous == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, previous);
            }
        }
    }

    @Test
    public void loadsRocketMqAndApplicationConfigurationsIndependently() {
        LoggerContext isolated = (LoggerContext) org.apache.rocketmq.logging.org.slf4j.LoggerFactory.getILoggerFactory();
        assertTrue(isolated.getLogger("probe").isDebugEnabled());
        assertFalse(org.slf4j.LoggerFactory.getLogger("probe").isInfoEnabled());
        assertTrue(org.slf4j.LoggerFactory.getLogger("probe").isWarnEnabled());
        assertTrue(isolated.getLogger("ROOT").getAppender("test-console") instanceof CustomConsoleAppender);
        assertTrue(new ProcessIdConverter().convert(null).matches("-?\\d+"));
    }
}

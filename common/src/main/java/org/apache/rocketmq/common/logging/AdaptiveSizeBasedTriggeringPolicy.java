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

package org.apache.rocketmq.common.logging;

import ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy;
import ch.qos.logback.core.util.DefaultInvocationGate;
import java.io.File;

/** Retains the adaptive file-size check used by the shipped RocketMQ Logback configuration. */
public class AdaptiveSizeBasedTriggeringPolicy<E> extends SizeBasedTriggeringPolicy<E> {
    private final DefaultInvocationGate gate = new DefaultInvocationGate();

    @Override
    public boolean isTriggeringEvent(File activeFile, E event) {
        return !gate.isTooSoon(System.currentTimeMillis()) && activeFile.length() >= getMaxFileSize().getSize();
    }
}

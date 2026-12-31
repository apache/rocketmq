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
package org.apache.rocketmq.tieredstore.common;

import java.util.Locale;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class FileSegmentTypeTest {

    @Test
    public void getTypeCodeTest() {
        assertEquals(0, FileSegmentType.COMMIT_LOG.getCode());
        assertEquals(1, FileSegmentType.CONSUME_QUEUE.getCode());
        assertEquals(2, FileSegmentType.INDEX.getCode());
    }

    @Test
    public void getTypeFromValueTest() {
        assertEquals(FileSegmentType.COMMIT_LOG, FileSegmentType.valueOf(0));
        assertEquals(FileSegmentType.CONSUME_QUEUE, FileSegmentType.valueOf(1));
        assertEquals(FileSegmentType.INDEX, FileSegmentType.valueOf(2));
    }

    @Test
    public void getLowerCaseNameIsLocaleIndependent() {
        // Metric labels must not change with the JVM default locale. Under a
        // Turkish locale, String.toLowerCase() maps 'I' to dotless 'i', which
        // would corrupt labels such as COMMIT_LOG.
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(new Locale("tr", "TR"));
            assertEquals("commit_log", FileSegmentType.COMMIT_LOG.getLowerCaseName());
            assertEquals("consume_queue", FileSegmentType.CONSUME_QUEUE.getLowerCaseName());
            assertEquals("index", FileSegmentType.INDEX.getLowerCaseName());
        } finally {
            Locale.setDefault(original);
        }
    }
}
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
package org.apache.rocketmq.controller.metrics;

import java.util.Locale;
import org.junit.Test;

import static org.junit.Assert.assertEquals;

public class ControllerMetricsConstantTest {

    @Test
    public void testGetLowerCaseNameIsLocaleIndependent() {
        // Metric labels must not change with the JVM default locale. Under a
        // Turkish locale, String.toLowerCase() maps 'I' to dotless 'i', which
        // would corrupt labels such as TIMEOUT.
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(new Locale("tr", "TR"));
            assertEquals("success", ControllerMetricsConstant.RequestHandleStatus.SUCCESS.getLowerCaseName());
            assertEquals("failed", ControllerMetricsConstant.RequestHandleStatus.FAILED.getLowerCaseName());
            assertEquals("timeout", ControllerMetricsConstant.RequestHandleStatus.TIMEOUT.getLowerCaseName());
            assertEquals("append", ControllerMetricsConstant.DLedgerOperation.APPEND.getLowerCaseName());
            assertEquals("success", ControllerMetricsConstant.DLedgerOperationStatus.SUCCESS.getLowerCaseName());
            assertEquals("failed", ControllerMetricsConstant.DLedgerOperationStatus.FAILED.getLowerCaseName());
            assertEquals("timeout", ControllerMetricsConstant.DLedgerOperationStatus.TIMEOUT.getLowerCaseName());
            assertEquals("new_master_elected",
                ControllerMetricsConstant.ElectionResult.NEW_MASTER_ELECTED.getLowerCaseName());
            assertEquals("keep_current_master",
                ControllerMetricsConstant.ElectionResult.KEEP_CURRENT_MASTER.getLowerCaseName());
            assertEquals("no_master_elected",
                ControllerMetricsConstant.ElectionResult.NO_MASTER_ELECTED.getLowerCaseName());
        } finally {
            Locale.setDefault(original);
        }
    }
}

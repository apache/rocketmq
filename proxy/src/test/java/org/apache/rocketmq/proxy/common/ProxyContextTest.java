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


package org.apache.rocketmq.proxy.common;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.IntStream;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class ProxyContextTest {
    @Test
    public void testNestedForkAndNullShadowing() {
        ProxyContext root = ProxyContext.create().setClientID("client").setAction("root");
        root.getValue().put("key", "original");
        ProxyContext first = root.fork().setAction("first").withVal("key", null);
        ProxyContext nested = first.fork().setClientID("second");
        assertEquals("client", first.getClientID());
        assertEquals("second", nested.getClientID());
        assertEquals("first", nested.getAction());
        assertNull(nested.getVal("key"));
        assertTrue(nested.getValue().containsKey("key"));
        assertNull(nested.getValue().get("key"));
        assertEquals("original", root.fork().getVal("key"));
        assertEquals("root", root.getAction());
    }

    @Test
    public void testChildGrowthAndSnapshot() {
        ProxyContext root = ProxyContext.create().withVal("shared", "root");
        ProxyContext child = root.fork();
        for (int i = 0; i < 32; i++) {
            child.withVal("k" + i, i);
        }
        Map<String, Object> snapshot = child.getValue();
        child.withVal("k0", "updated");
        assertEquals(0, snapshot.get("k0"));
        assertEquals("updated", child.fork().getVal("k0"));
        assertEquals(31, snapshot.get("k31"));
        assertEquals("root", snapshot.get("shared"));
        assertFalse(root.getValue().containsKey("k0"));
    }

    @Test
    public void testParallelWritersHaveSeparateMaps() {
        ProxyContext root = ProxyContext.create().setClientID("parent");
        Map<String, Object> before = new HashMap<>(root.getValue());
        IntStream.range(0, 10000).parallel().forEach(i -> {
            ProxyContext child = root.fork().withVal("request", i);
            assertEquals("parent", child.getClientID());
            assertEquals(i, child.getValue().get("request"));
        });
        assertEquals(before, root.getValue());
    }
}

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
package org.apache.rocketmq.controller.impl;

import com.alipay.sofa.jraft.conf.Configuration;
import com.alipay.sofa.jraft.entity.PeerId;
import java.util.Map;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class JRaftControllerPeerAddressTest {
    @Test
    public void testLearnerBetweenVotersKeepsItsRpcAddress() {
        String initConf = "localhost:9880,localhost:9881:1/learner,localhost:9882";
        Configuration configuration = new Configuration();
        assertTrue(configuration.parse(initConf));

        Map<PeerId, String> addresses = JRaftController.parsePeerAddresses(initConf,
            "localhost:9770,localhost:9771,localhost:9772");

        assertEquals(3, addresses.size());
        assertEquals("localhost:9770", addresses.get(configuration.getPeers().get(0)));
        assertEquals("localhost:9771", addresses.get(configuration.listLearners().get(0)));
        assertEquals("localhost:9772", addresses.get(configuration.getPeers().get(1)));
    }

    @Test
    public void testVotersWithoutLearners() {
        Map<PeerId, String> addresses = JRaftController.parsePeerAddresses(
            "localhost:9880,localhost:9881", "localhost:9770,localhost:9771");
        assertEquals("localhost:9770", addresses.get(new PeerId("localhost", 9880)));
        assertEquals("localhost:9771", addresses.get(new PeerId("localhost", 9881)));
    }

    @Test
    public void testInvalidPeerIsNotIgnored() {
        assertThrows(IllegalArgumentException.class, () ->
            JRaftController.parsePeerAddresses("localhost:bad/learner", "localhost:9770"));
        assertThrows(IllegalArgumentException.class, () ->
            JRaftController.parsePeerAddresses("localhost:9881/learner-extra", "localhost:9770"));
    }

    @Test
    public void testLearnerNeedsAnRpcAddress() {
        assertThrows(IllegalArgumentException.class, () ->
            JRaftController.parsePeerAddresses("localhost:9880,localhost:9881/learner", "localhost:9770"));
    }
}

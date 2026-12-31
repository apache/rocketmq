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
package org.apache.rocketmq.store.ha.autoswitch;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class AutoSwitchHAClientTest {

    @Test
    public void testMasterAddressChangedOnlyWhenConnectedToAnotherAddress() {
        // No new address has been set: keep the current connection.
        assertFalse(AutoSwitchHAClient.isMasterAddressChanged(null, "127.0.0.1:10912"));
        // Not connected yet: the run loop will connect to the latest address anyway.
        assertFalse(AutoSwitchHAClient.isMasterAddressChanged("127.0.0.1:10912", null));
        // The address is unchanged: no need to reconnect.
        assertFalse(AutoSwitchHAClient.isMasterAddressChanged("127.0.0.1:10912", "127.0.0.1:10912"));
        // The address was corrected by a later registration while the old connection is alive.
        assertTrue(AutoSwitchHAClient.isMasterAddressChanged("127.0.0.1:10912", "127.0.0.1:20912"));
    }
}

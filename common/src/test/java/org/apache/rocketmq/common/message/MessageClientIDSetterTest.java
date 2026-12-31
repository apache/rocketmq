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

package org.apache.rocketmq.common.message;

import org.apache.rocketmq.common.UtilAll;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Calendar;

import static org.assertj.core.api.Assertions.assertThat;

public class MessageClientIDSetterTest {

    @Test
    public void testTimeAtCurrentMillisecond() {
        Calendar month = Calendar.getInstance();
        month.clear();
        month.set(2024, Calendar.JANUARY, 1);
        long start = month.getTimeInMillis();
        month.add(Calendar.MONTH, -1);
        long previousStart = month.getTimeInMillis();

        for (int length : new int[] {16, 28}) {
            byte[] bytes = new byte[length];
            ByteBuffer.wrap(bytes).putInt(length - 6, 1234);
            String id = UtilAll.bytes2string(bytes);
            assertThat(MessageClientIDSetter.getNearlyTimeFromID(id, start + 1234).getTime()).isEqualTo(start + 1234);
            assertThat(MessageClientIDSetter.getNearlyTimeFromID(id, start + 1235).getTime()).isEqualTo(start + 1234);
            assertThat(MessageClientIDSetter.getNearlyTimeFromID(id, start + 1233).getTime())
                .isEqualTo(previousStart + 1234);
        }
    }

    @Test
    public void testGetTimeFromID() {
        long before = System.currentTimeMillis();
        String uniqID = MessageClientIDSetter.createUniqID();
        long after = System.currentTimeMillis();
        assertThat(MessageClientIDSetter.getNearlyTimeFromID(uniqID).getTime()).isBetween(before, after);
    }

    @Test
    public void testGetCountFromID() {
        String uniqID = MessageClientIDSetter.createUniqID();
        String uniqID2 = MessageClientIDSetter.createUniqID();
        String idHex = uniqID.substring(uniqID.length() - 4);
        String idHex2 = uniqID2.substring(uniqID2.length() - 4);
        int s1 = Integer.parseInt(idHex, 16);
        int s2 = Integer.parseInt(idHex2, 16);
        assertThat(s1 == s2 - 1).isTrue();
    }


    @Test
    public void testGetIPStrFromID() {
        byte[] ip = UtilAll.getIP();
        String ipStr = (4 == ip.length) ? UtilAll.ipToIPv4Str(ip) : UtilAll.ipToIPv6Str(ip);

        String uniqID = MessageClientIDSetter.createUniqID();
        String ipStrFromID = MessageClientIDSetter.getIPStrFromID(uniqID);

        assertThat(ipStr).isEqualTo(ipStrFromID);
    }


    @Test
    public void testGetPidFromID() {
        // Temporary fix on MacOS
        short pid = (short) UtilAll.getPid();

        String uniqID = MessageClientIDSetter.createUniqID();
        short pidFromID = (short) MessageClientIDSetter.getPidFromID(uniqID);

        assertThat(pid).isEqualTo(pidFromID);
    }
}

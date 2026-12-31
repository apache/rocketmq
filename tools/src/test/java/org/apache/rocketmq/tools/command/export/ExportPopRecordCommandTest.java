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
package org.apache.rocketmq.tools.command.export;

import java.util.Collections;
import java.util.HashMap;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.protocol.body.ClusterInfo;
import org.apache.rocketmq.remoting.protocol.route.BrokerData;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.apache.rocketmq.tools.command.SubCommandException;
import org.junit.Test;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ExportPopRecordCommandTest {
    private static final String BROKER = "127.0.0.1:10911";
    private static final String REPLICA = "127.0.0.1:10912";
    private static final long TIMEOUT = TimeUnit.SECONDS.toMillis(30);
    private final DefaultMQAdminExt admin = mock(DefaultMQAdminExt.class);

    @Test
    public void dryRunSkipsBrokerExport() throws Exception {
        when(admin.getBrokerConfig(BROKER)).thenReturn(new Properties());

        execute("-b", BROKER, "-d", "true");

        verify(admin).getBrokerConfig(BROKER);
        verify(admin, never()).exportPopRecords(anyString(), anyLong());
    }

    @Test
    public void explicitFalseExportsBrokerRecords() throws Exception {
        when(admin.getBrokerConfig(BROKER)).thenReturn(new Properties());

        execute("-b", BROKER, "-d", "false");

        verify(admin).exportPopRecords(BROKER, TIMEOUT);
    }

    @Test
    public void exportsByDefault() throws Exception {
        when(admin.getBrokerConfig(BROKER)).thenReturn(new Properties());

        execute("-b", BROKER);

        verify(admin).exportPopRecords(BROKER, TIMEOUT);
    }

    @Test
    public void dryRunSkipsAllClusterAddresses() throws Exception {
        mockCluster();

        execute("-c", "cluster", "--dryRun", "TRUE");

        verify(admin).examineBrokerClusterInfo();
        verify(admin, never()).exportPopRecords(anyString(), anyLong());
    }

    @Test
    public void explicitFalseExportsEachClusterAddress() throws Exception {
        mockCluster();

        execute("-c", "cluster", "--dryRun", "false");

        verify(admin).exportPopRecords(BROKER, TIMEOUT);
        verify(admin).exportPopRecords(REPLICA, TIMEOUT);
    }

    @Test
    public void invalidDryRunValueCannotTriggerExport() throws Exception {
        when(admin.getBrokerConfig(BROKER)).thenReturn(new Properties());

        assertThrows(SubCommandException.class, () -> execute("-b", BROKER, "-d", "ture"));
        verify(admin, never()).start();
        verify(admin, never()).exportPopRecords(anyString(), anyLong());
    }

    private void mockCluster() throws Exception {
        HashMap<Long, String> addresses = new HashMap<>();
        addresses.put(0L, BROKER);
        addresses.put(1L, REPLICA);
        ClusterInfo cluster = new ClusterInfo();
        cluster.setClusterAddrTable(Collections.singletonMap("cluster", Collections.singleton("broker")));
        cluster.setBrokerAddrTable(Collections.singletonMap("broker", new BrokerData("cluster", "broker", addresses)));
        when(admin.examineBrokerClusterInfo()).thenReturn(cluster);
    }

    private void execute(String... args) throws Exception {
        ExportPopRecordCommand command = new ExportPopRecordCommand() {
            @Override
            DefaultMQAdminExt createAdmin(RPCHook rpcHook) {
                return admin;
            }
        };
        Options options = command.buildCommandlineOptions(new Options());
        CommandLine commandLine = new DefaultParser().parse(options, args);
        command.execute(commandLine, options, null);
        verify(admin).shutdown();
    }
}

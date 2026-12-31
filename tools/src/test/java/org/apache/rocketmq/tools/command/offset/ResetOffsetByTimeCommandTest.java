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
package org.apache.rocketmq.tools.command.offset;

import java.util.Arrays;
import java.util.Collections;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.protocol.body.ResetOffsetBody;
import org.apache.rocketmq.srvutil.ServerUtil;
import org.apache.rocketmq.tools.admin.DefaultMQAdminExt;
import org.apache.rocketmq.tools.command.SubCommandException;
import org.apache.rocketmq.tools.command.server.NameServerMocker;
import org.apache.rocketmq.tools.command.server.ServerResponseMocker;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ResetOffsetByTimeCommandTest {

    private ServerResponseMocker brokerMocker;

    private ServerResponseMocker nameServerMocker;

    @Before
    public void before() {
        brokerMocker = startOneBroker();
        nameServerMocker = NameServerMocker.startByDefaultConf(brokerMocker.listenPort());
    }

    @After
    public void after() {
        brokerMocker.shutdown();
        nameServerMocker.shutdown();
    }

    @Test
    public void testExecute() throws SubCommandException {
        ResetOffsetByTimeCommand cmd = new ResetOffsetByTimeCommand();
        Options options = ServerUtil.buildCommandlineOptions(new Options());
        String[] subargs = new String[] {
            "-g default-group", "-t unit-test", "-s 1412131213231", "-f false",
            String.format("-n localhost:%d", nameServerMocker.listenPort())};
        final CommandLine commandLine =
            ServerUtil.parseCmdLine("mqadmin " + cmd.commandName(), subargs,
                cmd.buildCommandlineOptions(options), new DefaultParser());
        cmd.execute(commandLine, options, null);
    }

    @Test
    public void testClusterOptionDoesNotSelectCppClient() throws Exception {
        verifyReset("LmqParentTopic", false, "-c", "LmqParentTopic");
    }

    @Test
    public void testCplusOptionSelectsCppClient() throws Exception {
        verifyReset(null, true, "--cplus");
    }

    @Test
    public void testCplusOptionWithClusterOption() throws Exception {
        verifyReset("LmqParentTopic", true, "--cplus", "-c", "LmqParentTopic");
    }

    private void verifyReset(String clusterName, boolean isC, String... extraArgs) throws Exception {
        String topic = "%LMQ%topic-test";
        String group = "group-test";
        long timestamp = 1412131213231L;
        DefaultMQAdminExt adminExt = mock(DefaultMQAdminExt.class);
        when(adminExt.resetOffsetByTimestamp(clusterName, topic, group, timestamp, true, isC))
            .thenReturn(Collections.singletonMap(new MessageQueue(topic, "broker-a", 0), 100L));
        ResetOffsetByTimeCommand cmd = new ResetOffsetByTimeCommand() {
            @Override
            DefaultMQAdminExt createDefaultMQAdminExt(RPCHook rpcHook) {
                return adminExt;
            }
        };
        String[] baseArgs = new String[] {"-g", group, "-t", topic, "-s", String.valueOf(timestamp)};
        String[] subargs = Arrays.copyOf(baseArgs, baseArgs.length + extraArgs.length);
        System.arraycopy(extraArgs, 0, subargs, baseArgs.length, extraArgs.length);
        Options options = ServerUtil.buildCommandlineOptions(new Options());
        CommandLine commandLine = ServerUtil.parseCmdLine("mqadmin " + cmd.commandName(), subargs,
            cmd.buildCommandlineOptions(options), new DefaultParser());

        cmd.execute(commandLine, options, null);

        verify(adminExt).resetOffsetByTimestamp(clusterName, topic, group, timestamp, true, isC);
        verify(adminExt).shutdown();
    }

    private ServerResponseMocker startOneBroker() {
        ResetOffsetBody resetOffsetBody = new ResetOffsetBody();
        // start broker
        return ServerResponseMocker.startServer(resetOffsetBody.encode());
    }
}

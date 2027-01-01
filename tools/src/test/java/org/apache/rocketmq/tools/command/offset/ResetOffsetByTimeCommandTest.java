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

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.rocketmq.remoting.RPCHook;
import org.apache.rocketmq.remoting.protocol.RequestCode;
import org.apache.rocketmq.remoting.protocol.body.ResetOffsetBody;
import org.apache.rocketmq.remoting.protocol.header.ResetOffsetRequestHeader;
import org.apache.rocketmq.srvutil.ServerUtil;
import org.apache.rocketmq.tools.command.SubCommandException;
import org.apache.rocketmq.tools.command.server.NameServerMocker;
import org.apache.rocketmq.tools.command.server.ServerResponseMocker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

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
    public void testIncompleteQueueTargetDoesNotResetWholeTopic() throws Exception {
        ResetOffsetByTimeCommand cmd = new ResetOffsetByTimeCommand();
        Options options = cmd.buildCommandlineOptions(ServerUtil.buildCommandlineOptions(new Options()));
        String broker = "127.0.0.1:" + brokerMocker.listenPort();
        String[] base = {"-g", "default-group", "-t", "unit-test", "-s", "0",
            "-n", "127.0.0.1:" + nameServerMocker.listenPort()};
        String[][] targets = {
            {"-q", "0"},
            {"-b", broker},
            {"-o", "42"},
            {"-b", broker, "-q", "-1"},
            {"-b", broker, "-q", "bad"},
            {"-b", broker, "-q", "2147483648"},
            {"--queue", "0", "--offset", "42"},
            {"-b", " ", "-q", "0", "-o", "42"}
        };
        RPCHook hook = mock(RPCHook.class);
        for (String[] target : targets) {
            CommandLine line = new DefaultParser().parse(options, ArrayUtils.addAll(base, target));
            SubCommandException error = Assert.assertThrows(SubCommandException.class,
                () -> cmd.execute(line, options, hook));
            Assert.assertTrue(error.getMessage(), error.getMessage().contains("-b") && error.getMessage().contains("-q"));
        }
        verifyNoInteractions(hook);
    }

    @Test
    public void testZeroQueueIdWithExplicitOffset() throws Exception {
        ResetOffsetByTimeCommand cmd = new ResetOffsetByTimeCommand();
        Options options = cmd.buildCommandlineOptions(ServerUtil.buildCommandlineOptions(new Options()));
        String[] args = {"-g", "default-group", "-t", "unit-test", "-s", "0",
            "-n", "127.0.0.1:" + nameServerMocker.listenPort(),
            "-b", "127.0.0.1:" + brokerMocker.listenPort(), "-q", "0", "-o", "42"};
        RPCHook hook = mock(RPCHook.class);
        cmd.execute(new DefaultParser().parse(options, args), options, hook);

        verify(hook).doBeforeRequest(anyString(), argThat(request -> {
            if (request.getCode() != RequestCode.INVOKE_BROKER_TO_RESET_OFFSET) {
                return false;
            }
            ResetOffsetRequestHeader header = (ResetOffsetRequestHeader) request.readCustomHeader();
            return header.getQueueId() == 0 && header.getOffset() == 42L;
        }));
    }

    private ServerResponseMocker startOneBroker() {
        ResetOffsetBody resetOffsetBody = new ResetOffsetBody();
        // start broker
        return ServerResponseMocker.startServer(resetOffsetBody.encode());
    }
}

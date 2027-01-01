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

import java.text.ParseException;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.apache.rocketmq.remoting.protocol.body.ResetOffsetBody;
import org.apache.rocketmq.srvutil.ServerUtil;
import org.apache.rocketmq.tools.command.SubCommandException;
import org.apache.rocketmq.tools.command.server.NameServerMocker;
import org.apache.rocketmq.tools.command.server.ServerResponseMocker;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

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
    public void testRejectInvalidTimestamps() throws Exception {
        ResetOffsetByTimeCommand cmd = new ResetOffsetByTimeCommand();
        Options options = cmd.buildCommandlineOptions(ServerUtil.buildCommandlineOptions(new Options()));
        String[] invalid = {"2023-02-29#00:00:00:000", "2024-02-29#24:00:00:000", "2024-02-29#15:17:03:987UTC"};
        for (String value : invalid) {
            String[] args = {"-g", "default-group", "-t", "unit-test", "-s", value,
                "-n", "127.0.0.1:" + nameServerMocker.listenPort()};
            CommandLine line = new DefaultParser().parse(options, args);
            SubCommandException error = Assert.assertThrows(value, SubCommandException.class,
                () -> cmd.execute(line, options, null));
            Assert.assertTrue(value, error.getCause() instanceof ParseException);
        }
    }

    @Test
    public void testAcceptLeapDay() throws Exception {
        ResetOffsetByTimeCommand cmd = new ResetOffsetByTimeCommand();
        Options options = cmd.buildCommandlineOptions(ServerUtil.buildCommandlineOptions(new Options()));
        String[] args = {"-g", "default-group", "-t", "unit-test", "-s", "2024-02-29#15:17:03:987",
            "-n", "127.0.0.1:" + nameServerMocker.listenPort()};
        cmd.execute(new DefaultParser().parse(options, args), options, null);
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

    private ServerResponseMocker startOneBroker() {
        ResetOffsetBody resetOffsetBody = new ResetOffsetBody();
        // start broker
        return ServerResponseMocker.startServer(resetOffsetBody.encode());
    }
}

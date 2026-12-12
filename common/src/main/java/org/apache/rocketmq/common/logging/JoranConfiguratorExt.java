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

package org.apache.rocketmq.common.logging;

import ch.qos.logback.classic.joran.JoranConfigurator;
import ch.qos.logback.core.joran.spi.JoranException;
import com.google.common.io.CharStreams;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;

public class JoranConfiguratorExt extends JoranConfigurator {
    private InputStream transformXml(InputStream in) throws IOException {
        try {
            String str = CharStreams.toString(new InputStreamReader(in, StandardCharsets.UTF_8));
            // The same XML works with the standard server backend and the relocated SDK backend.
            String backendPackage = JoranConfigurator.class.getPackage().getName().replace(".classic.joran", "");
            if (!backendPackage.startsWith("org.apache.rocketmq.logging.")) {
                // Server Logback 1.3.6+ otherwise checks the file size only once a minute.
                String standardPolicy = "ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy";
                String rocketmqPolicy = AdaptiveSizeBasedTriggeringPolicy.class.getName();
                str = str.replace("\"" + standardPolicy + "\"", "\"" + rocketmqPolicy + "\"")
                    .replace("'" + standardPolicy + "'", "'" + rocketmqPolicy + "'");
            }
            str = str.replace("\"ch.qos.logback.", "\"" + backendPackage + ".")
                .replace("io.github.aliyunmq.logback.extensions.CustomConsoleAppender", CustomConsoleAppender.class.getName())
                .replace("io.github.aliyunmq.logback.extensions.ProcessIdConverter", ProcessIdConverter.class.getName());
            return new ByteArrayInputStream(str.getBytes(StandardCharsets.UTF_8));
        } finally {
            if (null != in) {
                in.close();
            }
        }
    }

    public final void doConfigure0(URL url) throws JoranException {
        InputStream in = null;
        try {
            informContextOfURLUsedForConfiguration(getContext(), url);
            URLConnection urlConnection = url.openConnection();
            // per http://jira.qos.ch/browse/LBCORE-105
            // per http://jira.qos.ch/browse/LBCORE-127
            urlConnection.setUseCaches(false);

            InputStream temp = urlConnection.getInputStream();
            in = transformXml(temp);

            doConfigure(in, url.toExternalForm());
        } catch (IOException ioe) {
            String errMsg = "Could not open URL [" + url + "].";
            addError(errMsg, ioe);
            throw new JoranException(errMsg, ioe);
        } finally {
            if (in != null) {
                try {
                    in.close();
                } catch (IOException ioe) {
                    String errMsg = "Could not close input stream";
                    addError(errMsg, ioe);
                    throw new JoranException(errMsg, ioe);
                }
            }
        }
    }
}

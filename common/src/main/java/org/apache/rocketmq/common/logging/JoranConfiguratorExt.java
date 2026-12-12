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
    private static final String BACKEND_PACKAGE = JoranConfigurator.class.getPackage().getName().replace(".classic.joran", "");
    static final boolean ISOLATED = BACKEND_PACKAGE.startsWith("org.apache.rocketmq.logging.");

    private String transformXml(String xml) {
        if (!ISOLATED) {
            // Server Logback 1.3.6+ otherwise checks the file size only once a minute.
            String policy = "ch.qos.logback.core.rolling.SizeBasedTriggeringPolicy";
            String adaptive = AdaptiveSizeBasedTriggeringPolicy.class.getName();
            xml = xml.replace("\"" + policy + "\"", "\"" + adaptive + "\"")
                .replace("'" + policy + "'", "'" + adaptive + "'");
        }
        return xml.replace("\"ch.qos.logback.", "\"" + BACKEND_PACKAGE + ".")
            .replace("'ch.qos.logback.", "'" + BACKEND_PACKAGE + ".")
            .replace("io.github.aliyunmq.logback.extensions.CustomConsoleAppender", CustomConsoleAppender.class.getName())
            .replace("io.github.aliyunmq.logback.extensions.ProcessIdConverter", ProcessIdConverter.class.getName());
    }

    public final void doConfigure0(URL url) throws JoranException {
        informContextOfURLUsedForConfiguration(getContext(), url);
        try {
            URLConnection connection = url.openConnection();
            connection.setUseCaches(false);
            try (InputStream in = connection.getInputStream()) {
                String xml = CharStreams.toString(new InputStreamReader(in, StandardCharsets.UTF_8));
                doConfigure(new ByteArrayInputStream(transformXml(xml).getBytes(StandardCharsets.UTF_8)), url.toExternalForm());
            }
        } catch (IOException e) {
            String message = "Could not open URL [" + url + "].";
            addError(message, e);
            throw new JoranException(message, e);
        }
    }
}

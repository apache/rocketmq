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

package org.apache.rocketmq.build;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.maven.plugins.shade.DefaultShader;
import org.apache.maven.plugins.shade.ShadeRequest;
import org.apache.maven.plugins.shade.filter.Filter;
import org.apache.maven.plugins.shade.filter.SimpleFilter;
import org.apache.maven.plugins.shade.relocation.SimpleRelocator;
import org.apache.maven.plugins.shade.resource.ServicesResourceTransformer;
import org.codehaus.plexus.logging.Logger;
import org.codehaus.plexus.logging.console.ConsoleLogger;

/** Builds the public Bazel libraries with the relocations used for Maven SDK publication. */
public final class SdkShader {
    private SdkShader() {
    }

    public static void main(String[] args) throws Exception {
        Set<File> inputs = new LinkedHashSet<>();
        List<Filter> filters = new ArrayList<>();
        for (int i = 1; i < args.length; i++) {
            File input = new File(args[i]);
            inputs.add(input);
            if (input.getName().startsWith("logback-classic-")) {
                filters.add(new SimpleFilter(Collections.singleton(input), Collections.emptySet(),
                    Collections.singleton("META-INF/services/ch.qos.logback.classic.spi.Configurator")));
            }
        }
        filters.add(new SimpleFilter(inputs, Collections.emptySet(), new LinkedHashSet<>(Arrays.asList(
            "META-INF/MANIFEST.MF", "module-info.class", "META-INF/versions/*/module-info.class"))));
        ShadeRequest request = new ShadeRequest();
        request.setJars(inputs);
        request.setUberJar(new File(args[0]));
        request.setRelocators(Arrays.asList(
            new SimpleRelocator("org.slf4j", "org.apache.rocketmq.logging.org.slf4j", null, null),
            new SimpleRelocator("ch.qos.logback", "org.apache.rocketmq.logging.ch.qos.logback", null, null),
            new SimpleRelocator("^logback\\.configurationFile$", "rmq.logback.configurationFile", null, null, true),
            new SimpleRelocator("^logback(-test)?\\.xml$", "rmq.logback$1.xml", null, null, true),
            new SimpleRelocator("^java:comp/env/logback/(configuration-resource|context-name)$",
                "java:comp/env/rmq.logback/$1", null, null, true)));
        request.setResourceTransformers(Collections.singletonList(new ServicesResourceTransformer()));
        request.setFilters(filters);
        DefaultShader shader = new DefaultShader();
        shader.enableLogging(new ConsoleLogger(Logger.LEVEL_WARN, "sdk-shade"));
        shader.shade(request);
    }
}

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
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import org.apache.maven.plugins.shade.DefaultShader;
import org.apache.maven.plugins.shade.ShadeRequest;
import org.apache.maven.plugins.shade.filter.SimpleFilter;
import org.apache.maven.plugins.shade.relocation.Relocator;
import org.apache.maven.plugins.shade.relocation.SimpleRelocator;
import org.apache.maven.plugins.shade.resource.ManifestResourceTransformer;
import org.apache.maven.plugins.shade.resource.ResourceTransformer;
import org.apache.maven.plugins.shade.resource.ServicesResourceTransformer;
import org.codehaus.plexus.logging.Logger;
import org.codehaus.plexus.logging.console.ConsoleLogger;

/** The same build-time relocation rules are used by Maven and Bazel. */
public final class Shade {
    private Shade() {
    }

    public static void main(String[] args) throws Exception {
        Set<File> jars = new LinkedHashSet<>();
        for (String input : Arrays.copyOfRange(args, 2, args.length)) {
            jars.add(new File(input));
        }
        Set<String> excludes = new LinkedHashSet<>(Arrays.asList(
            "META-INF/MANIFEST.MF", "module-info.class", "META-INF/versions/*/module-info.class",
            "module-info.java", "META-INF/*.SF", "META-INF/*.RSA", "META-INF/*.DSA"));
        List<Relocator> rules = new ArrayList<>();
        List<ResourceTransformer> resources = new ArrayList<>();
        resources.add(new ServicesResourceTransformer());
        switch (args[0]) {
            case "logback":
                resources.add(manifest("rocketmq-logging", new File(args[2])));
                rules.add(relocate("ch.qos.logback", "org.apache.rocketmq.logging.ch.qos.logback"));
                rules.add(constant("^logback\\.configurationFile$", "rmq.logback.configurationFile"));
                rules.add(constant("^logback(-test)?\\.xml$", "rmq.logback$1.xml"));
                rules.add(constant("^java:comp/env/logback/(configuration-resource|context-name)$",
                    "java:comp/env/rmq.logback/$1"));
                excludes.add("META-INF/services/ch.qos.logback.classic.spi.Configurator");
                rules.add(relocate("org.slf4j", "org.apache.rocketmq.logging.org.slf4j"));
                break;
            case "slf4j":
                rules.add(relocate("org.slf4j", "org.apache.rocketmq.logging.org.slf4j"));
                break;
            case "haproxy":
                resources.add(manifest("rocketmq-grpc-netty", new File(args[2])));
                rules.add(relocate("io.netty", "io.grpc.netty.shaded.io.netty"));
                break;
            default:
                throw new IllegalArgumentException("Unknown library: " + args[0]);
        }
        ShadeRequest request = new ShadeRequest();
        request.setShadeSourcesContent(true);
        request.setJars(jars);
        request.setUberJar(new File(args[1]));
        request.setRelocators(rules);
        request.setFilters(Collections.singletonList(new SimpleFilter(jars, Collections.emptySet(), excludes)));
        request.setResourceTransformers(resources);
        DefaultShader shader = new DefaultShader();
        shader.enableLogging(new ConsoleLogger(Logger.LEVEL_WARN, "shade"));
        shader.shade(request);
    }

    private static ManifestResourceTransformer manifest(String title, File upstream) throws IOException {
        Map<String, Object> entries = new LinkedHashMap<>();
        entries.put("Manifest-Version", "1.0");
        entries.put("Implementation-Title", title);
        try (JarFile jar = new JarFile(upstream)) {
            String version = jar.getManifest().getMainAttributes().getValue(Attributes.Name.IMPLEMENTATION_VERSION);
            entries.put("Implementation-Version", version + "-rocketmq");
        }
        // Start from a fresh manifest. Upstream OSGi and multi-release headers
        // describe the original packages and must not be imported or relocated.
        ManifestResourceTransformer transformer = new ManifestResourceTransformer() {
            @Override
            public boolean canTransformResource(String resource) {
                return false;
            }
        };
        transformer.setManifestEntries(entries);
        return transformer;
    }

    private static Relocator relocate(String from, String to) {
        return new SimpleRelocator(from, to, null, null);
    }

    private static Relocator constant(String from, String to) {
        return new SimpleRelocator(from, to, null, null, true);
    }
}

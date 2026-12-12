<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
  -->

# Shaded runtime libraries

The `rocketmq-shaded` parent groups the relocated logging libraries, the server logging bridge and the HAProxy codec for the Proxy's gRPC transport.

Maven and Bazel use the same relocation rules in `tool/org/apache/rocketmq/build/Shade.java`. Maven generates classes before compilation so a clean reactor can run `mvn test` without first installing the libraries.

| Artifact | Inputs and compatibility |
| --- | --- |
| `rocketmq-slf4j-api` | SLF4J 2.0.3 under `org.apache.rocketmq.logging.org.slf4j`. |
| `rocketmq-logback-classic` | Logback Classic/Core 1.3.5. Uses `rocketmq-slf4j-api` as a dependency so only one JAR owns the isolated API. Preserves the `rmq.logback` configuration names and the extension class names used in client XML. The consumer supplies the Logback configurator, as `rocketmq-common` does. |
| `rocketmq-shaded-slf4j-api-bridge` | Registers a standard SLF4J provider that delegates to the isolated logger, marker and MDC factories. Server modules select this provider. |
| `rocketmq-grpc-netty-codec-haproxy` | Netty's HAProxy codec 4.1.79.Final under `io.grpc.netty.shaded.io.netty`. Its input version follows the existing codec independently of the unshaded remoting transport. |

The two Logback extensions come from [rocketmq-logging 1.0.1](https://github.com/aliyunmq/rocketmq-logging/tree/c14642b14f6ee66eb610ab80f07acca391df3fd3/rocketmq-logback-extensions). The server bridge is adapted from the [1.0.0 source release](https://repo.maven.apache.org/maven2/io/github/aliyunmq/rocketmq-shaded-slf4j-api-bridge/1.0.0/rocketmq-shaded-slf4j-api-bridge-1.0.0-sources.jar). Both are Apache-2.0 licensed. The build uses the sources in this directory.

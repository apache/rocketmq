#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

def sdk_library(name, external_deps, sdk_deps):
    """Publishes the existing Bazel label using the isolated copy of this component."""
    inputs = [":" + name + "_server"]
    if name == "common":
        inputs += [
            ":sdk_logging_config",
            "@rocketmq_build_tools//:ch_qos_logback_logback_classic",
            "@rocketmq_build_tools//:ch_qos_logback_logback_core",
            "@rocketmq_build_tools//:org_slf4j_slf4j_api",
        ]
    native.genrule(
        name = name + "_isolated",
        srcs = inputs,
        tools = ["//sdk:shader"],
        outs = ["rocketmq-" + name + ".jar"],
        cmd = "$(location //sdk:shader) $@ " + " ".join(["$(location %s)" % dep for dep in inputs]),
    )
    native.java_import(
        name = name,
        jars = [":" + name + "_isolated"],
        deps = external_deps + sdk_deps,
        visibility = ["//visibility:public"],
    )

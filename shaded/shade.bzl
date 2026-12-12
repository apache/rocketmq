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

def relocated_jar(name, inputs, srcs = [], deps = []):
    """Relocate only the named upstream jars, never their transitive dependencies."""
    native.genrule(
        name = name + "_relocate",
        srcs = inputs,
        outs = [name + "-relocated.jar"],
        tools = [":shader"],
        cmd = "$(location :shader) " + name + " $@ " + " ".join(['"$(location %s)"' % jar for jar in inputs]),
    )
    native.java_import(
        name = name + "_classes",
        jars = [":" + name + "_relocate"],
        deps = deps,
    )
    native.java_library(
        name = name,
        srcs = srcs,
        exports = [":" + name + "_classes"],
        deps = [":" + name + "_classes"] + deps if srcs else [],
    )

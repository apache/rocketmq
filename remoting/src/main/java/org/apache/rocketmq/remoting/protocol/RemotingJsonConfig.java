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
package org.apache.rocketmq.remoting.protocol;

import com.alibaba.fastjson2.JSONReader;
import java.util.EnumSet;

/** Shared by a proxy's listeners and authorization configs, including their shallow copies. */
public final class RemotingJsonConfig {
    private volatile JSONReader.Feature[] features = new JSONReader.Feature[0];

    public void update(boolean supportSmartMatch, boolean allowUnQuotedFieldNames, boolean base64StringAsByteArray) {
        EnumSet<JSONReader.Feature> enabled = EnumSet.noneOf(JSONReader.Feature.class);
        if (supportSmartMatch) {
            enabled.add(JSONReader.Feature.SupportSmartMatch);
        }
        if (allowUnQuotedFieldNames) {
            enabled.add(JSONReader.Feature.AllowUnQuotedFieldNames);
        }
        if (base64StringAsByteArray) {
            enabled.add(JSONReader.Feature.Base64StringAsByteArray);
        }
        features = enabled.toArray(new JSONReader.Feature[0]);
    }

    public boolean isEnabled() {
        return features.length != 0;
    }

    JSONReader.Feature[] features() {
        return features;
    }
}

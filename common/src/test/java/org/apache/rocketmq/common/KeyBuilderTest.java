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

package org.apache.rocketmq.common;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class KeyBuilderTest {
    String topic = "test-topic";
    String group = "test-group";

    @Test
    public void testBuildPopRetryTopic() {
        assertThat(KeyBuilder.buildPopRetryTopicV2(topic, group)).isEqualTo(MixAll.RETRY_GROUP_TOPIC_PREFIX + group + "+" + topic);
    }

    @Test
    public void testBuildPopRetryTopicV1() {
        assertThat(KeyBuilder.buildPopRetryTopicV1(topic, group)).isEqualTo(MixAll.RETRY_GROUP_TOPIC_PREFIX + group + "_" + topic);
    }

    @Test
    public void testParseNormalTopic() {
        String popRetryTopic = KeyBuilder.buildPopRetryTopicV2(topic, group);
        assertThat(KeyBuilder.parseNormalTopic(popRetryTopic, group)).isEqualTo(topic);

        String popRetryTopicV1 = KeyBuilder.buildPopRetryTopicV1(topic, group);
        assertThat(KeyBuilder.parseNormalTopic(popRetryTopicV1, group)).isEqualTo(topic);

        popRetryTopic = KeyBuilder.buildPopRetryTopicV2(topic, group);
        assertThat(KeyBuilder.parseNormalTopic(popRetryTopic)).isEqualTo(topic);
    }

    @Test
    public void testParsePopRetryTopicForGroup() {
        for (String retryTopic : new String[] {"%RETRY%group_a_topic_b", "%RETRY%group_a+topic_b"}) {
            assertThat(KeyBuilder.parsePopRetryTopicForGroup(retryTopic, "group_a")).isEqualTo("topic_b");
            assertThat(KeyBuilder.parsePopRetryTopicForGroup(retryTopic, "group_b")).isNull();
        }
        assertThat(KeyBuilder.parsePopRetryTopicForGroup("%RETRY%group_a+topic_b", "group")).isNull();
        assertThat(KeyBuilder.parsePopRetryTopicForGroup("%RETRY%group_", "group")).isEmpty();
        assertThat(KeyBuilder.parsePopRetryTopicForGroup("%RETRY%group+ ", "group")).isEqualTo(" ");
    }

    @Test
    public void testParsePopRetryTopicRequiresGroupAndSeparator() {
        for (String retryTopic : new String[] {null, "topic", "%RETRY%group", "%RETRY%group2_topic", "%RETRY%group-topic"}) {
            assertThat(KeyBuilder.parsePopRetryTopicForGroup(retryTopic, "group")).isNull();
        }
        assertThat(KeyBuilder.parsePopRetryTopicForGroup("%RETRY%null+topic", null)).isNull();
        assertThat(KeyBuilder.parsePopRetryTopicForGroup("%RETRY%_topic", "")).isNull();
    }

    @Test
    public void testParseGroup() {
        String popRetryTopic = KeyBuilder.buildPopRetryTopicV2(topic, group);
        assertThat(KeyBuilder.parseGroup(popRetryTopic)).isEqualTo(group);
    }

    @Test
    public void testIsPopRetryTopicV2() {
        String popRetryTopic = KeyBuilder.buildPopRetryTopicV2(topic, group);
        assertThat(KeyBuilder.isPopRetryTopicV2(popRetryTopic)).isEqualTo(true);
        String popRetryTopicV1 = KeyBuilder.buildPopRetryTopicV1(topic, group);
        assertThat(KeyBuilder.isPopRetryTopicV2(popRetryTopicV1)).isEqualTo(false);
    }
}
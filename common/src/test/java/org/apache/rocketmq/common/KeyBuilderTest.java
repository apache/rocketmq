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
    public void testParseGroup() {
        String popRetryTopic = KeyBuilder.buildPopRetryTopicV2(topic, group);
        assertThat(KeyBuilder.parseGroup(popRetryTopic)).isEqualTo(group);
    }

    @Test
    public void testParseGroupWithConsumerGroup() {
        String retry = MixAll.getRetryTopic("orders_eu");
        assertThat(KeyBuilder.parseGroup(retry, "orders_eu")).isEqualTo("orders_eu");
        assertThat(KeyBuilder.parseGroup(retry, "orders")).isEqualTo("orders");
        assertThat(KeyBuilder.parseGroup(retry, "order")).isEqualTo("orders_eu");
        assertThat(KeyBuilder.parseGroup(KeyBuilder.buildPopRetryTopicV2(topic, "orders_eu"), "orders"))
            .isEqualTo("orders_eu");
        assertThat(KeyBuilder.parseGroup("%RETRY%orders+", "orders")).isNull();
        assertThat(KeyBuilder.parseGroup("%RETRY%orders+eu+", "orders")).isNull();
        assertThat(KeyBuilder.parseGroup("%RETRY%orders+eu+extra", "orders")).isNull();
    }

    @Test
    public void testIsPopRetryTopicV2() {
        String popRetryTopic = KeyBuilder.buildPopRetryTopicV2(topic, group);
        assertThat(KeyBuilder.isPopRetryTopicV2(popRetryTopic)).isEqualTo(true);
        String popRetryTopicV1 = KeyBuilder.buildPopRetryTopicV1(topic, group);
        assertThat(KeyBuilder.isPopRetryTopicV2(popRetryTopicV1)).isEqualTo(false);
    }
}
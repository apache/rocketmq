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

package org.apache.rocketmq.broker.lite;

import org.apache.commons.lang3.tuple.Triple;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.common.lite.LiteUtil;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.store.exception.ConsumeQueueException;
import org.rocksdb.RocksDBException;

import java.util.function.Function;

public class LiteLifecycleManager extends AbstractLiteLifecycleManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(LoggerName.ROCKETMQ_POP_LITE_LOGGER_NAME);

    public LiteLifecycleManager(BrokerController brokerController, LiteSharding liteSharding) {
        super(brokerController, liteSharding);
    }

    @Override
    public long getMaxOffsetInQueue(String lmqName) {
        try {
            return messageStore.getMaxOffsetInQueue(lmqName, 0);
        } catch (ConsumeQueueException e) {
            LOGGER.error("getMaxOffsetInQueue error. {}", lmqName, e);
            return 0L;
        }
    }

    @Override
    public void forEachLiteTopic(Function<Triple<String, Long, Long>, Boolean> function) {
        try {
            messageStore.getQueueStore().forEachQueueKey((topic, queueId) -> {
                if (queueId != 0 || !LiteUtil.isLiteTopicQueue(topic)) {
                    return true;
                }
                long maxOffset;
                try {
                    maxOffset = messageStore.getMaxOffsetInQueue(topic, 0);
                } catch (ConsumeQueueException e) {
                    throw new IllegalStateException("forEachLiteTopic failed to read the max offset of " + topic, e);
                }
                Triple<String, Long, Long> triple = Triple.of(topic, maxOffset, null);
                try {
                    return function.apply(triple);
                } catch (Throwable e) {
                    LOGGER.error("forEachLiteTopic error. {}", topic, e);
                    return false;
                }
            });
        } catch (RocksDBException e) {
            // an incomplete enumeration must not be mistaken for an empty one
            throw new IllegalStateException("forEachLiteTopic failed to enumerate the queues", e);
        }
    }
}

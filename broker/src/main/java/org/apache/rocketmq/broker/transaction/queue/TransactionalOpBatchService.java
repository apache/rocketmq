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
package org.apache.rocketmq.broker.transaction.queue;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.ServiceThread;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;

public class TransactionalOpBatchService extends ServiceThread {
    private static final Logger LOGGER = LoggerFactory.getLogger(LoggerName.TRANSACTION_LOGGER_NAME);

    private BrokerController brokerController;
    private TransactionalMessageServiceImpl transactionalMessageService;
    private final LongSupplier nanoClock;

    private long wakeupTimestampNanos = 0;


    public TransactionalOpBatchService(BrokerController brokerController,
                                       TransactionalMessageServiceImpl transactionalMessageService) {
        this(brokerController, transactionalMessageService, System::nanoTime);
    }

    TransactionalOpBatchService(BrokerController brokerController,
                                TransactionalMessageServiceImpl transactionalMessageService,
                                LongSupplier nanoClock) {
        this.brokerController = brokerController;
        this.transactionalMessageService = transactionalMessageService;
        this.nanoClock = nanoClock;
    }

    @Override
    public String getServiceName() {
        return TransactionalOpBatchService.class.getSimpleName();
    }

    @Override
    public void run() {
        LOGGER.info("Start transaction op batch thread!");
        long checkIntervalNanos = TimeUnit.MILLISECONDS.toNanos(
            brokerController.getBrokerConfig().getTransactionOpBatchInterval());
        wakeupTimestampNanos = nanoClock.getAsLong() + checkIntervalNanos;
        while (!this.isStopped()) {
            long intervalNanos = wakeupTimestampNanos - nanoClock.getAsLong();
            long waitMillis = 0L;
            if (intervalNanos <= 0) {
                wakeup();
            } else {
                waitMillis = TimeUnit.NANOSECONDS.toMillis(intervalNanos);
                if (waitMillis == 0) {
                    waitMillis = 1;
                }
            }
            this.waitForRunning(waitMillis);
        }
        LOGGER.info("End transaction op batch thread!");
    }

    @Override
    protected void onWaitEnd() {
        wakeupTimestampNanos = transactionalMessageService.batchSendOpMessage();
    }
}

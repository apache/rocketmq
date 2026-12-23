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
package org.apache.rocketmq.broker;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.MixAll;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.config.BrokerRole;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.ha.DefaultHAService;
import org.apache.rocketmq.store.ha.HAConnection;

/** Producer admission and route withdrawal are deliberately separate from store writability. */
final class SlaveAvailabilityWriteGuard {
    private static final Logger LOG = LoggerFactory.getLogger(LoggerName.BROKER_LOGGER_NAME);

    enum State {
        WAITING_FOR_SLAVE, WRITABLE, OFFLINE_PENDING, READ_ONLY;

        boolean maskWrite() {
            return this == WAITING_FOR_SLAVE || this == READ_ONLY;
        }
    }

    static final class Snapshot {
        final State state;
        final HAConnection admitted;
        final long unavailableSince;
        final long routeGeneration;

        Snapshot(State state, HAConnection admitted, long unavailableSince, long routeGeneration) {
            this.state = state;
            this.admitted = admitted;
            this.unavailableSince = unavailableSince;
            this.routeGeneration = routeGeneration;
        }
    }

    private final MessageStore store;
    private final DefaultHAService haService;
    private final long timeoutNanos;
    private final LongSupplier nanoTime;
    private final LongConsumer routeChanged;
    private final LongAdder rejected = new LongAdder();
    private volatile Snapshot current;
    private volatile long publishedGeneration;

    static void validate(BrokerConfig broker, MessageStoreConfig store) {
        if (broker.getSlaveOfflineTimeoutMs() < 0) {
            throw new IllegalArgumentException("slaveOfflineTimeoutMs must be nonnegative");
        }
        if (broker.isAutoDisableWriteWhenSlaveOffline() && (broker.getBrokerId() != MixAll.MASTER_ID
            || store.getBrokerRole() != BrokerRole.SYNC_MASTER || store.getTotalReplicas() != 2
            || store.getInSyncReplicas() != 2 || !broker.isEnableHAService() || broker.isEnableControllerMode()
            || broker.isEnableSlaveActingMaster() || store.isEnableDLegerCommitLog() || store.isDuplicationEnable())) {
            throw new IllegalArgumentException("autoDisableWriteWhenSlaveOffline requires a traditional SYNC_MASTER "
                + "with brokerId=0, enableHAService=true, totalReplicas=2 and inSyncReplicas=2");
        }
    }

    SlaveAvailabilityWriteGuard(MessageStore store, long timeoutMs, LongSupplier nanoTime, LongConsumer routeChanged) {
        this.store = store;
        if (!(store.getHaService() instanceof DefaultHAService)) {
            throw new IllegalArgumentException("autoDisableWriteWhenSlaveOffline requires DefaultHAService");
        }
        this.haService = (DefaultHAService) store.getHaService();
        this.timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        this.nanoTime = nanoTime;
        this.routeChanged = routeChanged;
        this.current = new Snapshot(State.WAITING_FOR_SLAVE, null, nanoTime.getAsLong(), 1);
    }

    Snapshot snapshot() {
        return current;
    }

    boolean rejectSend() {
        Snapshot observed = current;
        if (observed.admitted != null) {
            if (observed.admitted == haService.getSingleTransferConnection()) {
                return false;
            }
            // Do not wait for the next monitor tick to notice a closed connection.
            synchronized (this) {
                if (current == observed) {
                    loseConnection(nanoTime.getAsLong());
                }
            }
        }
        rejected.increment();
        return true;
    }

    synchronized void reconcile() {
        long now = nanoTime.getAsLong();
        HAConnection candidate = haService.getSingleTransferConnection();
        if (current.state == State.WRITABLE) {
            if (candidate == current.admitted) {
                return; // Normal replication lag is not an outage.
            }
            loseConnection(now);
        }
        if (candidate != null) {
            // Only the current connection's own ACK can prove readiness, including on an empty master.
            long target = store.getMaxPhyOffset();
            long ack = candidate.getSlaveAckOffset();
            if (ack >= 0 && ack >= target && ack <= store.getMaxPhyOffset()
                && candidate == haService.getSingleTransferConnection()) {
                transition(State.WRITABLE, candidate, 0);
                return;
            }
        }
        if (current.state == State.OFFLINE_PENDING && now - current.unavailableSince >= timeoutNanos) {
            transition(State.READ_ONLY, null, current.unavailableSince);
        }
    }

    private void loseConnection(long now) {
        transition(timeoutNanos == 0 ? State.READ_ONLY : State.OFFLINE_PENDING, null, now);
    }

    private void transition(State state, HAConnection admitted, long since) {
        Snapshot previous = current;
        boolean changed = previous.state.maskWrite() != state.maskWrite();
        current = new Snapshot(state, admitted, since, previous.routeGeneration + (changed ? 1 : 0));
        LOG.info("Slave write protection changed from {} to {}, mask write route: {}", previous.state, state, state.maskWrite());
        if (changed) {
            routeChanged.accept(current.routeGeneration);
        }
    }

    boolean needsRegistration(long generation) {
        return generation != publishedGeneration && generation == current.routeGeneration;
    }

    void registered(long generation) {
        if (generation == current.routeGeneration) {
            publishedGeneration = generation;
        }
    }

    void addRuntimeInfo(Map<String, String> info) {
        Snapshot observed = current;
        HAConnection candidate = haService.getSingleTransferConnection();
        long ack = candidate == null ? -1 : candidate.getSlaveAckOffset();
        String reason = observed.state == State.WRITABLE ? "NONE" : (candidate == null ? "NO_SLAVE" : "CATCHING_UP");
        long elapsed = observed.state == State.WRITABLE ? 0 : nanoTime.getAsLong() - observed.unavailableSince;
        info.put("slaveWriteProtectionState", observed.state.name());
        info.put("slaveWriteProtectionReason", reason);
        info.put("slaveOfflineDurationMs", String.valueOf(TimeUnit.NANOSECONDS.toMillis(elapsed)));
        info.put("slaveAckOffset", String.valueOf(ack));
        info.put("slaveCatchUpTargetOffset", String.valueOf(store.getMaxPhyOffset()));
        info.put("slaveWriteProtectionRejectedTotal", String.valueOf(rejected.sum()));
        info.put("slaveWriteProtectionRegistrationPending", String.valueOf(needsRegistration(observed.routeGeneration)));
    }
}

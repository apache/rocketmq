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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.rocketmq.broker.SlaveAvailabilityWriteGuard.State;
import org.apache.rocketmq.broker.out.BrokerOuterAPI;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.constant.PermName;
import org.apache.rocketmq.remoting.netty.NettyClientConfig;
import org.apache.rocketmq.remoting.netty.NettyServerConfig;
import org.apache.rocketmq.remoting.protocol.DataVersion;
import org.apache.rocketmq.remoting.protocol.body.TopicConfigSerializeWrapper;
import org.apache.rocketmq.remoting.protocol.namesrv.RegisterBrokerResult;
import org.apache.rocketmq.store.DefaultMessageStore;
import org.apache.rocketmq.store.MessageStore;
import org.apache.rocketmq.store.config.BrokerRole;
import org.apache.rocketmq.store.config.MessageStoreConfig;
import org.apache.rocketmq.store.ha.DefaultHAService;
import org.apache.rocketmq.store.ha.HAConnection;
import org.apache.rocketmq.store.ha.HAConnectionState;
import org.junit.Before;
import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class SlaveAvailabilityWriteGuardTest {
    private final AtomicLong clock = new AtomicLong();
    private final MessageStore store = mock(MessageStore.class);
    private final DefaultHAService ha = new DefaultHAService();
    private final List<Long> changes = new ArrayList<>();
    private SlaveAvailabilityWriteGuard guard;

    @Before
    public void setUp() throws Exception {
        DefaultMessageStore master = mock(DefaultMessageStore.class);
        when(master.getMessageStoreConfig()).thenReturn(new MessageStoreConfig());
        ha.init(master);
        when(store.getHaService()).thenReturn(ha);
        guard = new SlaveAvailabilityWriteGuard(store, 5000, clock::get, changes::add);
    }

    private HAConnection connect(long offset) {
        HAConnection connection = mock(HAConnection.class);
        when(connection.getCurrentState()).thenReturn(HAConnectionState.TRANSFER);
        when(connection.getSlaveAckOffset()).thenReturn(offset);
        ha.addConnection(connection);
        guard.reconcile();
        return connection;
    }

    private void disconnect(HAConnection connection) {
        when(connection.getCurrentState()).thenReturn(HAConnectionState.SHUTDOWN);
        ha.removeConnection(connection);
    }

    @Test
    public void requireCurrentAckAndOnlyCheckCatchUpWhenOpening() {
        assertThat(guard.snapshot().state).isEqualTo(State.WAITING_FOR_SLAVE);
        assertThat(guard.snapshot().state.maskWrite()).isTrue();
        assertThat(guard.rejectSend()).isTrue();
        HAConnection first = connect(-1);
        assertThat(guard.rejectSend()).isTrue();
        when(first.getSlaveAckOffset()).thenReturn(0L);
        guard.reconcile();
        assertThat(guard.rejectSend()).isFalse();

        when(store.getMaxPhyOffset()).thenReturn(100L);
        guard.reconcile();
        assertThat(guard.rejectSend()).isFalse();
        ha.getPush2SlaveMaxOffset().set(100);
        disconnect(first);
        assertThat(guard.rejectSend()).isTrue();
        assertThat(guard.snapshot().state).isEqualTo(State.OFFLINE_PENDING);
        assertThat(guard.snapshot().state.maskWrite()).isFalse();

        HAConnection second = connect(90);
        assertThat(guard.rejectSend()).isTrue();
        when(second.getSlaveAckOffset()).thenReturn(101L);
        guard.reconcile();
        assertThat(guard.rejectSend()).isTrue();
        when(store.getMaxPhyOffset()).thenReturn(101L, 102L);
        guard.reconcile();
        assertThat(guard.rejectSend()).isFalse();
        assertThat(changes).containsExactly(2L);
    }

    @Test
    public void reconnectWithoutCatchUpDoesNotResetDeadline() {
        when(store.getMaxPhyOffset()).thenReturn(50L);
        HAConnection first = connect(50);
        guard.registered(guard.snapshot().routeGeneration);
        disconnect(first);
        guard.reconcile();
        clock.set(TimeUnit.MILLISECONDS.toNanos(4999));
        HAConnection second = connect(-1);
        assertThat(guard.rejectSend()).isTrue();
        assertThat(guard.snapshot().state.maskWrite()).isFalse();
        disconnect(second);
        clock.set(TimeUnit.SECONDS.toNanos(5));
        HAConnection third = connect(49);
        guard.reconcile();
        assertThat(guard.snapshot().state).isEqualTo(State.READ_ONLY);
        assertThat(guard.snapshot().state.maskWrite()).isTrue();
        Map<String, String> info = new HashMap<>();
        guard.addRuntimeInfo(info);
        assertThat(info).containsEntry("slaveWriteProtectionReason", "CATCHING_UP")
            .containsEntry("slaveOfflineDurationMs", "5000").containsEntry("slaveWriteProtectionRejectedTotal", "1");
        long stale = guard.snapshot().routeGeneration;
        when(third.getSlaveAckOffset()).thenReturn(50L);
        guard.reconcile();
        guard.registered(stale);
        assertThat(guard.needsRegistration(stale)).isFalse();
        assertThat(guard.needsRegistration(guard.snapshot().routeGeneration)).isTrue();
        guard.registered(guard.snapshot().routeGeneration);
        guard.registered(stale);
        assertThat(guard.needsRegistration(guard.snapshot().routeGeneration)).isFalse();
        assertThat(guard.rejectSend()).isFalse();
        assertThat(changes).containsExactly(2L, 3L, 4L);
    }

    @Test
    public void zeroTimeoutMasksOnFirstRejectedSend() {
        guard = new SlaveAvailabilityWriteGuard(store, 0, clock::get, changes::add);
        HAConnection first = connect(0);
        when(first.getCurrentState()).thenReturn(HAConnectionState.SHUTDOWN);
        assertThat(guard.rejectSend()).isTrue();
        assertThat(guard.snapshot().state.maskWrite()).isTrue();
        assertThat(guard.rejectSend()).isTrue();
        guard.reconcile();
        assertThat(changes).containsExactly(2L, 3L);
    }

    @Test
    public void multipleTransferConnectionsAreNotProofOfReadiness() {
        HAConnection first = connect(0);
        HAConnection second = mock(HAConnection.class);
        when(second.getCurrentState()).thenReturn(HAConnectionState.TRANSFER);
        ha.addConnection(second);
        // A send can arrive before the next periodic reconciliation.
        assertThat(guard.rejectSend()).isTrue();
        guard.reconcile();
        assertThat(guard.rejectSend()).isTrue();
        disconnect(first);
        guard.reconcile();
        assertThat(guard.rejectSend()).isFalse();
    }

    @Test
    public void removedConnectionCannotAdmitBeforeNextTick() {
        HAConnection first = connect(0);
        ha.removeConnection(first);
        assertThat(guard.rejectSend()).isTrue();
        assertThat(guard.snapshot().state).isEqualTo(State.OFFLINE_PENDING);
    }

    @Test
    public void replacementDuringCatchUpMustProveItsOwnProgress() {
        HAConnection old = mock(HAConnection.class);
        HAConnection replacement = mock(HAConnection.class);
        when(old.getCurrentState()).thenReturn(HAConnectionState.TRANSFER);
        when(replacement.getCurrentState()).thenReturn(HAConnectionState.TRANSFER);
        when(replacement.getSlaveAckOffset()).thenReturn(-1L);
        when(old.getSlaveAckOffset()).thenAnswer(call -> {
            disconnect(old);
            ha.addConnection(replacement);
            return 0L;
        });
        ha.addConnection(old);
        guard.reconcile();
        assertThat(guard.rejectSend()).isTrue();
        guard.reconcile();
        assertThat(guard.rejectSend()).isTrue();
        when(replacement.getSlaveAckOffset()).thenReturn(0L);
        guard.reconcile();
        assertThat(guard.rejectSend()).isFalse();
    }

    @Test
    public void registrationCannotPublishOldPermissionsWithANewerVersion() {
        BrokerController broker = new BrokerController(new BrokerConfig(), new NettyServerConfig(),
            new NettyClientConfig(), new MessageStoreConfig());
        broker.slaveWriteGuard = guard;
        broker.setMessageStore(store);
        BrokerOuterAPI api = mock(BrokerOuterAPI.class);
        broker.brokerOuterAPI = api;
        when(api.getNameServerAddressList()).thenReturn(Collections.singletonList("ns1"));
        List<DataVersion> sent = new ArrayList<>();
        when(api.registerBrokerAll(any(), any(), any(), anyLong(), any(), any(), any(), anyBoolean(),
            anyInt(), anyBoolean(), anyBoolean(), any(), any(), any())).thenAnswer(call -> {
                TopicConfigSerializeWrapper wrapper = call.getArgument(5);
                // An admin update can advance the live version before the old payload is encoded.
                long before = wrapper.getDataVersion().getCounter().get();
                broker.getTopicConfigManager().updateDataVersion();
                sent.add(wrapper.getDataVersion());
                assertThat(wrapper.getDataVersion().getCounter().get()).isEqualTo(before);
                return Collections.singletonList(new RegisterBrokerResult());
            });
        broker.registerBrokerAll(false, false, true);
        assertThat(sent).hasSize(1);
    }

    @Test
    public void retryAllSplitsAndRestoreOnlyCurrentPermissions() {
        BrokerConfig config = new BrokerConfig();
        config.setAutoDisableWriteWhenSlaveOffline(true);
        config.setEnableSplitRegistration(true);
        config.setSplitRegistrationSize(2);
        BrokerController broker = new BrokerController(config, new NettyServerConfig(), new NettyClientConfig(), new MessageStoreConfig());
        broker.slaveWriteGuard = guard;
        broker.setMessageStore(store);
        BrokerOuterAPI api = mock(BrokerOuterAPI.class);
        broker.brokerOuterAPI = api;
        List<String> targets = new ArrayList<>(Arrays.asList("ns1", "ns2"));
        when(api.getNameServerAddressList()).thenReturn(targets);
        List<Long> versions = new ArrayList<>();
        Map<String, TopicConfig> advertised = new HashMap<>();
        when(api.registerBrokerAll(any(), any(), any(), anyLong(), any(), any(), any(), anyBoolean(),
            anyInt(), anyBoolean(), anyBoolean(), any(), any(), any())).thenAnswer(call -> {
                TopicConfigSerializeWrapper wrapper = call.getArgument(5);
                Set<String> recipients = call.getArgument(13);
                versions.add(wrapper.getDataVersion().getCounter().get());
                advertised.putAll(wrapper.getTopicConfigTable());
                if (versions.size() == 1) {
                    return Collections.singletonList(new RegisterBrokerResult());
                }
                if (versions.size() == 4) {
                    targets.set(1, "ns3");
                }
                if (versions.size() == 5) {
                    assertThat(recipients).containsExactlyInAnyOrder("ns1", "ns2");
                }
                if (versions.size() == 6) {
                    assertThat(recipients).containsExactlyInAnyOrder("ns1", "ns3");
                }
                return Arrays.asList(new RegisterBrokerResult(), new RegisterBrokerResult());
            });
        Map<String, TopicConfig> topics = broker.getTopicConfigManager().getTopicConfigTable();
        topics.clear();
        TopicConfig normal = new TopicConfig("normal", 3, 4, PermName.PERM_READ | PermName.PERM_WRITE, 1);
        normal.setOrder(true);
        topics.put("normal", normal);
        topics.put("read", new TopicConfig("read", 1, 1, PermName.PERM_READ));
        topics.put("write", new TopicConfig("write", 1, 1, PermName.PERM_WRITE));

        broker.registerBrokerAll(false, false, false);
        assertThat(guard.needsRegistration(1)).isTrue();
        assertThat(broker.getTopicRegistrationMask() & PermName.PERM_INHERIT).isEqualTo(PermName.PERM_INHERIT);
        assertThat(advertised.get("normal").getPerm()).isEqualTo(PermName.PERM_READ);
        assertThat(advertised.get("normal").getTopicSysFlag()).isEqualTo(1);
        assertThat(advertised.get("normal").isOrder()).isTrue();
        assertThat(advertised.get("write").getPerm()).isZero();
        assertThat(normal.getPerm()).isEqualTo(PermName.PERM_READ | PermName.PERM_WRITE);
        broker.registerSingleTopicAll(normal);
        verify(api).registerSingleTopicAll(eq(config.getBrokerName()), argThat(t -> t.getPerm() == PermName.PERM_READ), anyInt(), eq(true));
        advertised.clear();
        broker.registerIncrementBrokerData(normal, broker.getTopicConfigManager().getDataVersion());
        assertThat(advertised.get("normal").getPerm()).isEqualTo(PermName.PERM_READ);
        assertThat(guard.needsRegistration(1)).isTrue();
        broker.registerBrokerAll(false, false, false);
        assertThat(guard.needsRegistration(1)).as("targets changed between batches").isTrue();
        assertThat(versions.get(3)).isGreaterThan(versions.get(1));
        targets.add("ns3");
        broker.registerBrokerAll(false, false, false);
        assertThat(guard.needsRegistration(1)).as("both distinct targets acknowledged all batches").isFalse();

        config.setBrokerPermission(PermName.PERM_READ);
        connect(0);
        broker.registerBrokerAll(false, false, true);
        assertThat(advertised.get("normal").getPerm()).isEqualTo(PermName.PERM_READ);
        config.setBrokerPermission(PermName.PERM_READ | PermName.PERM_WRITE);
        broker.registerBrokerAll(false, false, true);
        assertThat(advertised.get("normal").getPerm()).isEqualTo(normal.getPerm());
        assertThat(advertised.get("read").getPerm()).isEqualTo(PermName.PERM_READ);
    }

    @Test
    public void validateTopologyOnlyWhenEnabled() {
        BrokerConfig broker = new BrokerConfig();
        MessageStoreConfig config = new MessageStoreConfig();
        assertThat(broker.isAutoDisableWriteWhenSlaveOffline()).isFalse();
        assertThat(broker.getSlaveOfflineTimeoutMs()).isEqualTo(5000);
        SlaveAvailabilityWriteGuard.validate(broker, config);
        broker.setAutoDisableWriteWhenSlaveOffline(true);
        assertThatThrownBy(() -> SlaveAvailabilityWriteGuard.validate(broker, config)).isInstanceOf(IllegalArgumentException.class);
        config.setBrokerRole(BrokerRole.SYNC_MASTER);
        config.setTotalReplicas(2);
        assertThatThrownBy(() -> SlaveAvailabilityWriteGuard.validate(broker, config)).hasMessageContaining("inSyncReplicas=2");
        config.setInSyncReplicas(2);
        SlaveAvailabilityWriteGuard.validate(broker, config);
        broker.setEnableControllerMode(true);
        assertThatThrownBy(() -> SlaveAvailabilityWriteGuard.validate(broker, config)).isInstanceOf(IllegalArgumentException.class);
        broker.setEnableControllerMode(false);
        broker.setSlaveOfflineTimeoutMs(-1);
        assertThatThrownBy(() -> SlaveAvailabilityWriteGuard.validate(broker, config)).hasMessageContaining("slaveOfflineTimeoutMs");
    }
}

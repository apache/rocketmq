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
package org.apache.rocketmq.broker.client;

import io.netty.channel.Channel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.rocketmq.broker.util.PositiveAtomicCounter;
import org.apache.rocketmq.common.BrokerConfig;
import org.apache.rocketmq.common.constant.LoggerName;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;
import org.apache.rocketmq.remoting.common.RemotingHelper;
import org.apache.rocketmq.remoting.protocol.body.ProducerInfo;
import org.apache.rocketmq.remoting.protocol.body.ProducerTableInfo;
import org.apache.rocketmq.store.stats.BrokerStatsManager;

public class ProducerManager {
    private static final Logger log = LoggerFactory.getLogger(LoggerName.BROKER_LOGGER_NAME);
    private static final long CHANNEL_EXPIRED_TIMEOUT = 1000 * 120;
    private static final int GET_AVAILABLE_CHANNEL_RETRY_COUNT = 3;
    private final ConcurrentMap<String /* group name */, ConcurrentMap<Channel, ClientChannelInfo>> groupChannelTable =
        new ConcurrentHashMap<>();
    private final ConcurrentMap<String, Channel> clientChannelTable = new ConcurrentHashMap<>();
    protected final BrokerStatsManager brokerStatsManager;
    private final BrokerConfig brokerConfig;
    private final PositiveAtomicCounter positiveAtomicCounter = new PositiveAtomicCounter();
    private final List<ProducerChangeListener> producerChangeListenerList = new CopyOnWriteArrayList<>();

    public ProducerManager() {
        this.brokerStatsManager = null;
        this.brokerConfig = null;
    }

    public ProducerManager(final BrokerStatsManager brokerStatsManager) {
        this.brokerStatsManager = brokerStatsManager;
        this.brokerConfig = null;
    }

    public ProducerManager(final BrokerStatsManager brokerStatsManager, final BrokerConfig brokerConfig) {
        this.brokerStatsManager = brokerStatsManager;
        this.brokerConfig = brokerConfig;
    }

    public int groupSize() {
        return this.groupChannelTable.size();
    }

    public boolean groupOnline(String group) {
        Map<Channel, ClientChannelInfo> channels = this.groupChannelTable.get(group);
        return channels != null && !channels.isEmpty();
    }

    public ConcurrentMap<String, ConcurrentMap<Channel, ClientChannelInfo>> getGroupChannelTable() {
        return groupChannelTable;
    }

    public ProducerTableInfo getProducerTable() {
        Map<String, List<ProducerInfo>> map = new HashMap<>();
        for (String group : this.groupChannelTable.keySet()) {
            for (Entry<Channel, ClientChannelInfo> entry : this.groupChannelTable.get(group).entrySet()) {
                ClientChannelInfo clientChannelInfo = entry.getValue();
                if (map.containsKey(group)) {
                    map.get(group).add(new ProducerInfo(
                        clientChannelInfo.getClientId(),
                        clientChannelInfo.getChannel().remoteAddress().toString(),
                        clientChannelInfo.getLanguage(),
                        clientChannelInfo.getVersion(),
                        clientChannelInfo.getLastUpdateTimestamp()
                    ));
                } else {
                    map.put(group, new ArrayList<>(Collections.singleton(new ProducerInfo(
                        clientChannelInfo.getClientId(),
                        clientChannelInfo.getChannel().remoteAddress().toString(),
                        clientChannelInfo.getLanguage(),
                        clientChannelInfo.getVersion(),
                        clientChannelInfo.getLastUpdateTimestamp()
                    ))));
                }
            }
        }
        return new ProducerTableInfo(map);
    }

    public void scanNotActiveChannel() {
        Iterator<Map.Entry<String, ConcurrentMap<Channel, ClientChannelInfo>>> iterator = this.groupChannelTable.entrySet().iterator();

        while (iterator.hasNext()) {
            Map.Entry<String, ConcurrentMap<Channel, ClientChannelInfo>> entry = iterator.next();

            final String group = entry.getKey();
            final ConcurrentMap<Channel, ClientChannelInfo> chlMap = entry.getValue();

            Iterator<Entry<Channel, ClientChannelInfo>> it = chlMap.entrySet().iterator();
            while (it.hasNext()) {
                Entry<Channel, ClientChannelInfo> item = it.next();
                // final Integer id = item.getKey();
                final ClientChannelInfo info = item.getValue();

                long diff = System.currentTimeMillis() - info.getLastUpdateTimestamp();
                if (diff > CHANNEL_EXPIRED_TIMEOUT && removeProducerChannel(chlMap, info, true) != null) {
                    log.warn(
                        "ProducerManager#scanNotActiveChannel: remove expired channel[{}] from ProducerManager groupChannelTable, producer group name: {}",
                        RemotingHelper.parseChannelRemoteAddr(info.getChannel()), group);
                    callProducerChangeListener(ProducerGroupEvent.CLIENT_UNREGISTER, group, info);
                    RemotingHelper.closeChannel(info.getChannel());
                }
            }

            if (chlMap.isEmpty() && groupChannelTable.remove(group, chlMap)) {
                log.warn("SCAN: remove expired channel from ProducerManager groupChannelTable, all clear, group={}", group);
                callProducerChangeListener(ProducerGroupEvent.GROUP_UNREGISTER, group, null);
            }
        }
    }

    public boolean doChannelCloseEvent(final String remoteAddr, final Channel channel) {
        boolean removed = false;
        if (channel != null) {
            if (this.brokerConfig != null && this.brokerConfig.isEnableFastChannelEventProcess()) {
                List<String> groups = ClientChannelAttributeHelper.getProducerGroups(channel);
                if (this.brokerConfig.isPrintChannelGroups() && groups.size() >= 5 && groups.size() >= this.brokerConfig.getPrintChannelGroupsMinNum()) {
                    log.warn("channel close event, too many producer groups one channel, {}, {}, {}", groups.size(), remoteAddr, groups);
                }
                for (String group : groups) {
                    if (null == group || group.length() == 0) {
                        continue;
                    }
                    ConcurrentMap<Channel, ClientChannelInfo> clientChannelInfoTable = this.groupChannelTable.get(group);
                    if (null == clientChannelInfoTable) {
                        continue;
                    }
                    final ClientChannelInfo clientChannelInfo =
                            clientChannelInfoTable.remove(channel);
                    if (clientChannelInfo != null) {
                        clientChannelTable.remove(clientChannelInfo.getClientId(), channel);
                        removed = true;
                        log.info(
                                "NETTY EVENT: remove channel[{}][{}] from ProducerManager groupChannelTable, producer group: {}",
                                clientChannelInfo.toString(), remoteAddr, group);
                        callProducerChangeListener(ProducerGroupEvent.CLIENT_UNREGISTER, group, clientChannelInfo);
                        if (clientChannelInfoTable.isEmpty()) {
                            ConcurrentMap<Channel, ClientChannelInfo> oldGroupTable = this.groupChannelTable.remove(group);
                            if (oldGroupTable != null) {
                                log.info("unregister a producer group[{}] from groupChannelTable", group);
                                callProducerChangeListener(ProducerGroupEvent.GROUP_UNREGISTER, group, null);
                            }
                        }
                    }
                }
                return removed;  // must return here, degrade to scanNotActiveChannel at worst.
            }
            for (final Map.Entry<String, ConcurrentMap<Channel, ClientChannelInfo>> entry : this.groupChannelTable.entrySet()) {
                final String group = entry.getKey();
                final ConcurrentMap<Channel, ClientChannelInfo> clientChannelInfoTable = entry.getValue();
                final ClientChannelInfo clientChannelInfo = clientChannelInfoTable.remove(channel);
                if (clientChannelInfo != null) {
                    clientChannelTable.remove(clientChannelInfo.getClientId(), channel);
                    removed = true;
                    log.info(
                        "NETTY EVENT: remove channel[{}][{}] from ProducerManager groupChannelTable, producer group: {}",
                        clientChannelInfo.toString(), remoteAddr, group);
                    callProducerChangeListener(ProducerGroupEvent.CLIENT_UNREGISTER, group, clientChannelInfo);
                    if (clientChannelInfoTable.isEmpty()) {
                        ConcurrentMap<Channel, ClientChannelInfo> oldGroupTable = this.groupChannelTable.remove(group);
                        if (oldGroupTable != null) {
                            log.info("unregister a producer group[{}] from groupChannelTable", group);
                            callProducerChangeListener(ProducerGroupEvent.GROUP_UNREGISTER, group, null);
                        }
                    }
                }

            }
        }
        return removed;
    }

    public void registerProducer(final String group, final ClientChannelInfo clientChannelInfo) {

        long start = System.currentTimeMillis();

        boolean allowNew = brokerConfig == null || brokerConfig.isEnableRegisterProducer()
            || !brokerConfig.isRejectTransactionMessage();
        ConcurrentMap<Channel, ClientChannelInfo> channelTable = allowNew
            ? groupChannelTable.computeIfAbsent(group, key -> new ConcurrentHashMap<>()) : groupChannelTable.get(group);
        AtomicBoolean added = new AtomicBoolean();
        if (channelTable != null) {
            channelTable.compute(clientChannelInfo.getChannel(), (channel, current) -> {
                if (current == null && !allowNew) {
                    return null;
                }
                if (current == null || clientChannelInfo.getRegistration() != null
                    && clientChannelInfo.getRegistration() != current.getRegistration()) {
                    added.set(current == null);
                    clientChannelTable.put(clientChannelInfo.getClientId(), channel);
                    current = clientChannelInfo;
                } else if (clientChannelInfo.getRegistration() != null) {
                    clientChannelTable.putIfAbsent(clientChannelInfo.getClientId(), channel);
                }
                current.setLastUpdateTimestamp(System.currentTimeMillis());
                return current;
            });
        }
        if (added.get()) {
            log.info("new producer connected, group: {} channel: {}", group, clientChannelInfo.toString());
            if (this.brokerConfig != null && this.brokerConfig.isEnableFastChannelEventProcess()) {
                ClientChannelAttributeHelper.addProducerGroup(clientChannelInfo.getChannel(), group);
            }
        }

        if (null != this.brokerStatsManager) {
            this.brokerStatsManager.incProducerRegisterTime((int) (System.currentTimeMillis() - start));
        }
    }

    public void unregisterProducer(final String group, final ClientChannelInfo clientChannelInfo) {
        ConcurrentMap<Channel, ClientChannelInfo> channelTable = this.groupChannelTable.get(group);
        if (null != channelTable && !channelTable.isEmpty()) {
            ClientChannelInfo old = removeProducerChannel(channelTable, clientChannelInfo, false);
            if (old != null) {
                log.info("unregister a producer[{}] from groupChannelTable {}", group, clientChannelInfo.toString());
                callProducerChangeListener(ProducerGroupEvent.CLIENT_UNREGISTER, group, old);
            }

            if (channelTable.isEmpty()) {
                this.groupChannelTable.remove(group);
                callProducerChangeListener(ProducerGroupEvent.GROUP_UNREGISTER, group, null);
                log.info("unregister a producer group[{}] from groupChannelTable", group);
            }
        }
    }

    private ClientChannelInfo removeProducerChannel(ConcurrentMap<Channel, ClientChannelInfo> table,
        ClientChannelInfo expected, boolean expired) {
        AtomicReference<ClientChannelInfo> removed = new AtomicReference<>();
        table.computeIfPresent(expected.getChannel(), (channel, current) -> {
            if (expired && (current != expected
                || System.currentTimeMillis() - current.getLastUpdateTimestamp() <= CHANNEL_EXPIRED_TIMEOUT)) {
                return current;
            }
            if (expected.getRegistration() != current.getRegistration()) {
                return current;
            }
            clientChannelTable.remove(current.getClientId(), channel);
            removed.set(current);
            return null;
        });
        return removed.get();
    }

    public Channel getAvailableChannel(String groupId) {
        return getAvailableChannel(groupId, null);
    }

    public Channel getAvailableChannel(String groupId, Predicate<Channel> filter) {
        if (groupId == null) {
            return null;
        }
        List<Channel> channelList;
        ConcurrentMap<Channel, ClientChannelInfo> channelClientChannelInfoHashMap = groupChannelTable.get(groupId);
        if (channelClientChannelInfoHashMap != null) {
            channelList = new ArrayList<>(channelClientChannelInfoHashMap.keySet());
        } else {
            log.warn("Check transaction failed, channel table is empty. groupId={}", groupId);
            return null;
        }

        int size = channelList.size();
        if (0 == size) {
            log.warn("Channel list is empty. groupId={}", groupId);
            return null;
        }

        Channel lastActiveChannel = null;

        int index = positiveAtomicCounter.incrementAndGet() % size;
        if (filter != null) {
            List<Channel> busyChannels = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                Channel candidate = channelList.get((index + i) % size);
                if (!candidate.isActive()) {
                    continue;
                }
                if (!candidate.isWritable()) {
                    busyChannels.add(candidate);
                } else if (filter.test(candidate)) {
                    return candidate;
                }
            }
            for (int i = busyChannels.size() - 1; i >= 0; i--) {
                Channel candidate = busyChannels.get(i);
                if (candidate.isActive() && filter.test(candidate)) {
                    return candidate;
                }
            }
            return null;
        }
        Channel channel = channelList.get(index);
        int count = 0;
        boolean isOk = channel.isActive() && channel.isWritable();
        while (count++ < GET_AVAILABLE_CHANNEL_RETRY_COUNT) {
            if (isOk) {
                return channel;
            }
            if (channel.isActive()) {
                lastActiveChannel = channel;
            }
            index = (++index) % size;
            channel = channelList.get(index);
            isOk = channel.isActive() && channel.isWritable();
        }

        return lastActiveChannel;
    }

    public Channel findChannel(String clientId) {
        return clientChannelTable.get(clientId);
    }

    private void callProducerChangeListener(ProducerGroupEvent event, String group,
        ClientChannelInfo clientChannelInfo) {
        for (ProducerChangeListener listener : producerChangeListenerList) {
            try {
                listener.handle(event, group, clientChannelInfo);
            } catch (Throwable t) {
                log.error("err when call producerChangeListener", t);
            }
        }
    }

    public void appendProducerChangeListener(ProducerChangeListener producerChangeListener) {
        producerChangeListenerList.add(producerChangeListener);
    }
}

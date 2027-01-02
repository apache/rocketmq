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
package org.apache.rocketmq.tieredstore.util;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.rocketmq.common.UtilAll;
import org.apache.rocketmq.common.message.MessageDecoder;
import org.apache.rocketmq.common.sysflag.MessageSysFlag;
import org.apache.rocketmq.tieredstore.common.SelectBufferResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MessageFormatUtil {

    private static final Logger log = LoggerFactory.getLogger(MessageStoreUtil.TIERED_STORE_LOGGER_NAME);

    public static final int MSG_ID_LENGTH = 8 + 8;
    public static final int MAGIC_CODE_POSITION = 4;
    public static final int QUEUE_OFFSET_POSITION = 20;
    public static final int PHYSICAL_OFFSET_POSITION = 28;
    public static final int SYS_FLAG_OFFSET_POSITION = 36;
    public static final int BORN_HOST_POSITION = 48;
    public static final int STORE_TIMESTAMP_POSITION = 56;
    public static final int STORE_HOST_POSITION = 64;

    /**
     * item size:           int, 4 bytes
     * magic code:          int, 4 bytes
     * max store timestamp: long, 8 bytes
     */
    public static final int COMMIT_LOG_CODA_SIZE = 4 + 8 + 4;
    public static final int BLANK_MAGIC_CODE = 0xBBCCDDEE ^ 1880681586 + 8;

    /**
     * commit log offset: long, 8 bytes
     * message size: int, 4 bytes
     * tag hash code: long, 8 bytes
     */
    public static final int CONSUME_QUEUE_UNIT_SIZE = 8 + 4 + 8;

    public static int getTotalSize(ByteBuffer message) {
        return message.getInt(message.position());
    }

    public static int getMagicCode(ByteBuffer message) {
        return message.getInt(message.position() + MAGIC_CODE_POSITION);
    }

    public static long getQueueOffset(ByteBuffer message) {
        return message.getLong(message.position() + QUEUE_OFFSET_POSITION);
    }

    public static long getCommitLogOffset(ByteBuffer message) {
        return message.getLong(message.position() + PHYSICAL_OFFSET_POSITION);
    }

    public static int getSysFlag(ByteBuffer message) {
        return message.getInt(message.position() + SYS_FLAG_OFFSET_POSITION);
    }

    /**
     * The born host and the store host take 8 bytes for IPv4 and 20 bytes for IPv6,
     * so the store timestamp and store host positions depend on the sys flag.
     */
    private static int getStoreTimestampPosition(int sysFlag) {
        int bornHostLength = (sysFlag & MessageSysFlag.BORNHOST_V6_FLAG) == 0 ? 4 + 4 : 16 + 4;
        return BORN_HOST_POSITION + bornHostLength;
    }

    public static long getStoreTimeStamp(ByteBuffer message) {
        return message.getLong(message.position() + getStoreTimestampPosition(getSysFlag(message)));
    }

    public static ByteBuffer getOffsetIdBuffer(ByteBuffer message) {
        int sysFlag = getSysFlag(message);
        int storeHostPosition = message.position() + getStoreTimestampPosition(sysFlag) + 8;
        int storeHostLength = (sysFlag & MessageSysFlag.STOREHOSTADDRESS_V6_FLAG) == 0 ? 4 + 4 : 16 + 4;
        ByteBuffer buffer = ByteBuffer.allocate(storeHostLength + 8);
        for (int i = 0; i < storeHostLength; i++) {
            buffer.put(message.get(storeHostPosition + i));
        }
        buffer.putLong(getCommitLogOffset(message));
        buffer.flip();
        return buffer;
    }

    public static String getOffsetId(ByteBuffer message) {
        return UtilAll.bytes2string(getOffsetIdBuffer(message).array());
    }

    public static Map<String, String> getProperties(ByteBuffer message) {
        return MessageDecoder.decodeProperties(message.slice());
    }

    public static long getCommitLogOffsetFromItem(ByteBuffer cqItem) {
        return cqItem.getLong(cqItem.position());
    }

    public static int getSizeFromItem(ByteBuffer cqItem) {
        return cqItem.getInt(cqItem.position() + 8);
    }

    public static long getTagCodeFromItem(ByteBuffer cqItem) {
        return cqItem.getLong(cqItem.position() + 12);
    }

    public static List<SelectBufferResult> splitMessageBuffer(ByteBuffer cqBuffer, ByteBuffer msgBuffer) {

        if (cqBuffer == null || msgBuffer == null) {
            log.error("MessageFormatUtil#splitMessageBuffer, cqBuffer={}, msgBuffer={}",
                cqBuffer == null ? "null" : "size=" + cqBuffer.remaining(),
                msgBuffer == null ? "null" : "size=" + msgBuffer.remaining());
            return new ArrayList<>();
        }

        cqBuffer.rewind();
        msgBuffer.rewind();

        List<SelectBufferResult> bufferResultList = new ArrayList<>(
            cqBuffer.remaining() / CONSUME_QUEUE_UNIT_SIZE);

        if (msgBuffer.remaining() == 0) {
            log.error("MessageFormatUtil#splitMessageBuffer, msgBuffer is empty, cqBufferSize={}", cqBuffer.remaining());
            return bufferResultList;
        }

        if (cqBuffer.remaining() == 0 || cqBuffer.remaining() % CONSUME_QUEUE_UNIT_SIZE != 0) {
            log.error("MessageFormatUtil#splitMessageBuffer, cqBuffer size invalid, cqBufferSize={}, msgBufferSize={}",
                cqBuffer.remaining(), msgBuffer.remaining());
            return bufferResultList;
        }

        try {
            long firstCommitLogOffset = MessageFormatUtil.getCommitLogOffsetFromItem(cqBuffer);

            for (int position = cqBuffer.position(); position < cqBuffer.limit();
                position += CONSUME_QUEUE_UNIT_SIZE) {

                cqBuffer.position(position);
                long logOffset = MessageFormatUtil.getCommitLogOffsetFromItem(cqBuffer);
                int bufferSize = MessageFormatUtil.getSizeFromItem(cqBuffer);
                long tagCode = MessageFormatUtil.getTagCodeFromItem(cqBuffer);

                int offset = (int) (logOffset - firstCommitLogOffset);
                if (offset + bufferSize > msgBuffer.limit()) {
                    log.error("MessageFormatUtil#splitMessageBuffer, message buffer offset exceeded limit, " +
                            "index={}, total={}, firstCommitLogOffset={}, logOffset={}, bufferSize={}, msgBufferLimit={}",
                        position / CONSUME_QUEUE_UNIT_SIZE, bufferResultList.size(), firstCommitLogOffset,
                        logOffset, bufferSize, msgBuffer.limit());
                    break;
                }

                msgBuffer.position(offset);
                int magicCode = getMagicCode(msgBuffer);
                if (magicCode == BLANK_MAGIC_CODE) {
                    offset += COMMIT_LOG_CODA_SIZE;
                    msgBuffer.position(offset);
                    magicCode = getMagicCode(msgBuffer);
                }
                if (magicCode != MessageDecoder.MESSAGE_MAGIC_CODE &&
                    magicCode != MessageDecoder.MESSAGE_MAGIC_CODE_V2) {
                    log.error("MessageFormatUtil#splitMessageBuffer, unknown magic code, " +
                            "index={}, messageOffset={}, logOffset={}, magicCode={}",
                        position / CONSUME_QUEUE_UNIT_SIZE, offset, logOffset, magicCode);
                    continue;
                }

                if (bufferSize != getTotalSize(msgBuffer)) {
                    log.error("MessageFormatUtil#splitMessageBuffer, message length not match, " +
                            "index={}, messageOffset={}, logOffset={}, commitLogLength={}, cqRecordedLength={}",
                        position / CONSUME_QUEUE_UNIT_SIZE, offset, logOffset, getTotalSize(msgBuffer), bufferSize);
                    continue;
                }

                ByteBuffer sliceBuffer = msgBuffer.slice();
                sliceBuffer.limit(bufferSize);
                bufferResultList.add(new SelectBufferResult(sliceBuffer, offset, bufferSize, tagCode));
            }
        } finally {
            cqBuffer.rewind();
            msgBuffer.rewind();
        }
        return bufferResultList;
    }
}

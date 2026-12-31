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

package org.apache.rocketmq.store.ha;

import org.apache.rocketmq.store.DefaultMessageStore;

/**
 * Replication progress for one connection. A reconnect starts a new session, possibly after truncation.
 */
public final class HAReplicationProgress {
    private volatile long ackOffset = -1;
    private long sentOffset;
    private long transferStart;

    public HAReplicationProgress(long initialMaxOffset) {
        this.sentOffset = initialMaxOffset;
    }

    // An empty slave may bootstrap from the last mapped file, skipping earlier files.
    public synchronized void startTransfer(long offset) {
        transferStart = offset;
    }

    public long getAckOffset() {
        return ackOffset;
    }

    /**
     * The first report describes the existing log after recovery. Zero requests the configured bootstrap
     * position. Further reports are bounded by complete frames written on this connection.
     * A valid report can be a heartbeat. Publish only the offset returned by getAckOffset().
     */
    public synchronized boolean acknowledge(long offset, DefaultMessageStore store) {
        if (offset < 0 || offset < ackOffset || offset > sentOffset || offset > store.getMaxPhyOffset()) {
            return false;
        }
        if (ackOffset < 0) {
            if (offset != 0 && offset < store.getMinPhyOffset()) {
                return false;
            }
            sentOffset = offset;
        } else if (offset != 0 && offset < transferStart) {
            return false;
        } else if (ackOffset == 0 && offset == transferStart) {
            // An empty slave can create its first mapped file from a heartbeat without copying any data.
            return true;
        }
        ackOffset = offset;
        return true;
    }

    // Only a completed handshake can establish the initial bound. A later handshake is not a data ACK.
    public synchronized boolean writeHandshake(long maxOffset, FrameWriter writer) throws Exception {
        if (!writer.write()) {
            return false;
        }
        if (ackOffset < 0) {
            sentOffset = maxOffset;
        }
        return true;
    }

    /**
     * Serialize the final nonblocking write and publication with ACK validation. A fast peer can reply
     * before the writer gets scheduled again. Partial writes leave the previous bound in place.
     */
    public synchronized boolean writeFrame(long endOffset, FrameWriter writer) throws Exception {
        if (!writer.write()) {
            return false;
        }
        // A heartbeat on an empty store may carry the uninitialized transfer position (-1).
        if (endOffset >= 0) {
            sentOffset = endOffset;
        }
        return true;
    }

    @FunctionalInterface
    public interface FrameWriter {
        boolean write() throws Exception;
    }
}

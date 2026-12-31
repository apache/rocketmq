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

package org.apache.rocketmq.client.common;

import java.util.Random;

public class ThreadLocalIndex {
    private final ThreadLocal<Integer> threadLocalIndex = new ThreadLocal<>();
    private final Random random = new Random();
    private final static int POSITIVE_MASK = 0x7FFFFFFF;

    private int currentIndex() {
        Integer index = this.threadLocalIndex.get();
        return index == null ? random.nextInt() : index;
    }

    public int incrementAndGet() {
        int index = currentIndex();
        this.threadLocalIndex.set(++index);
        return index & POSITIVE_MASK;
    }

    /**
     * Advances the index modulo the given bound, even when the initial counter is near overflow.
     *
     * @param bound exclusive upper bound, must be positive
     * @return the next index in the range [0, bound)
     */
    public int incrementAndGet(int bound) {
        if (bound <= 0) {
            throw new IllegalArgumentException("bound must be positive");
        }
        int index = currentIndex() & POSITIVE_MASK;
        if (index >= bound) {
            index %= bound;
        }
        int next = index == bound - 1 ? 0 : index + 1;
        this.threadLocalIndex.set(next);
        return next;
    }

    public void reset() {
        int index = Math.abs(random.nextInt(Integer.MAX_VALUE));
        this.threadLocalIndex.set(index);
    }

    @Override
    public String toString() {
        return "ThreadLocalIndex{" +
            "threadLocalIndex=" + threadLocalIndex.get() +
            '}';
    }
}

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

package org.apache.rocketmq.logging.bridge;

import java.util.Iterator;
import org.slf4j.Marker;

public final class MarkerAdapter implements Marker {
    private final org.apache.rocketmq.logging.org.slf4j.Marker delegate;

    public MarkerAdapter(org.apache.rocketmq.logging.org.slf4j.Marker delegate) {
        this.delegate = delegate;
    }

    static org.apache.rocketmq.logging.org.slf4j.Marker unwrap(Marker marker) {
        if (marker == null) {
            return null;
        }
        if (marker instanceof MarkerAdapter) {
            return ((MarkerAdapter) marker).delegate;
        }
        org.apache.rocketmq.logging.org.slf4j.Marker copy =
            org.apache.rocketmq.logging.org.slf4j.MarkerFactory.getDetachedMarker(marker.getName());
        marker.iterator().forEachRemaining(reference -> copy.add(unwrap(reference)));
        return copy;
    }

    @Override
    public String getName() {
        return delegate.getName();
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Marker && getName().equals(((Marker) other).getName());
    }

    @Override
    public int hashCode() {
        return getName().hashCode();
    }

    @Override
    public String toString() {
        return delegate.toString();
    }

    @Override
    public void add(Marker reference) {
        delegate.add(unwrap(reference));
    }

    @Override
    public boolean remove(Marker reference) {
        return delegate.remove(unwrap(reference));
    }

    @Override
    public boolean hasChildren() {
        return delegate.hasReferences();
    }

    @Override
    public boolean hasReferences() {
        return delegate.hasReferences();
    }

    @Override
    public Iterator<Marker> iterator() {
        final Iterator<org.apache.rocketmq.logging.org.slf4j.Marker> iterator = delegate.iterator();
        return new Iterator<Marker>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public Marker next() {
                return new MarkerAdapter(iterator.next());
            }

            @Override
            public void remove() {
                iterator.remove();
            }
        };
    }

    @Override
    public boolean contains(Marker other) {
        return delegate.contains(unwrap(other));
    }

    @Override
    public boolean contains(String name) {
        return delegate.contains(name);
    }
}

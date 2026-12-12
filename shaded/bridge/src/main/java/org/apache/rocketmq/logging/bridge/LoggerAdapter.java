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

import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.event.DefaultLoggingEvent;
import org.apache.rocketmq.logging.org.slf4j.spi.LocationAwareLogger;
import org.apache.rocketmq.logging.org.slf4j.spi.LoggingEventBuilder;
import org.slf4j.Marker;
import org.slf4j.event.Level;
import org.slf4j.event.LoggingEvent;
import org.slf4j.helpers.AbstractLogger;
import org.slf4j.spi.LoggingEventAware;

public final class LoggerAdapter extends AbstractLogger implements LoggingEventAware, org.slf4j.spi.LocationAwareLogger {
    private static final long serialVersionUID = 1L;
    private final Logger delegate;

    public LoggerAdapter(Logger delegate) {
        this.delegate = delegate;
        this.name = delegate.getName();
    }

    @Override
    protected String getFullyQualifiedCallerName() {
        // The public trace/debug/info/warn/error overloads live in AbstractLogger.
        return AbstractLogger.class.getName();
    }

    @Override
    protected void handleNormalizedLoggingCall(Level level, Marker marker, String message, Object[] args, Throwable cause) {
        log(marker, getFullyQualifiedCallerName(), level.toInt(), message, args, cause);
    }

    @Override
    public void log(Marker marker, String fqcn, int level, String message, Object[] args, Throwable cause) {
        if (delegate instanceof LocationAwareLogger) {
            ((LocationAwareLogger) delegate).log(MarkerAdapter.unwrap(marker), fqcn, level, message, args, cause);
            return;
        }
        LoggingEventBuilder builder = delegate.atLevel(org.apache.rocketmq.logging.org.slf4j.event.Level.intToLevel(level));
        if (marker != null) {
            builder.addMarker(MarkerAdapter.unwrap(marker));
        }
        if (args != null) {
            for (Object arg : args) {
                builder.addArgument(arg);
            }
        }
        builder.setCause(cause).log(message);
    }

    @Override
    public void log(LoggingEvent event) {
        org.apache.rocketmq.logging.org.slf4j.event.Level level =
            org.apache.rocketmq.logging.org.slf4j.event.Level.valueOf(event.getLevel().name());
        if (!(delegate instanceof org.apache.rocketmq.logging.org.slf4j.spi.LoggingEventAware)) {
            LoggingEventBuilder builder = delegate.atLevel(level);
            if (event.getMarkers() != null) {
                event.getMarkers().forEach(marker -> builder.addMarker(MarkerAdapter.unwrap(marker)));
            }
            if (event.getKeyValuePairs() != null) {
                event.getKeyValuePairs().forEach(pair -> builder.addKeyValue(pair.key, pair.value));
            }
            if (event.getArguments() != null) {
                event.getArguments().forEach(builder::addArgument);
            }
            builder.setCause(event.getThrowable()).log(event.getMessage());
            return;
        }

        DefaultLoggingEvent copy = new DefaultLoggingEvent(level, delegate);
        copy.setCallerBoundary(event.getCallerBoundary());
        copy.setMessage(event.getMessage());
        copy.setThrowable(event.getThrowable());
        copy.setTimeStamp(event.getTimeStamp());
        if (event.getArguments() != null) {
            event.getArguments().forEach(copy::addArgument);
        }
        if (event.getMarkers() != null) {
            event.getMarkers().forEach(marker -> copy.addMarker(MarkerAdapter.unwrap(marker)));
        }
        if (event.getKeyValuePairs() != null) {
            event.getKeyValuePairs().forEach(pair -> copy.addKeyValue(pair.key, pair.value));
        }
        ((org.apache.rocketmq.logging.org.slf4j.spi.LoggingEventAware) delegate).log(copy);
    }

    @Override
    public boolean isTraceEnabled() {
        return delegate.isTraceEnabled();
    }

    @Override
    public boolean isTraceEnabled(Marker marker) {
        return delegate.isTraceEnabled(MarkerAdapter.unwrap(marker));
    }

    @Override
    public boolean isDebugEnabled() {
        return delegate.isDebugEnabled();
    }

    @Override
    public boolean isDebugEnabled(Marker marker) {
        return delegate.isDebugEnabled(MarkerAdapter.unwrap(marker));
    }

    @Override
    public boolean isInfoEnabled() {
        return delegate.isInfoEnabled();
    }

    @Override
    public boolean isInfoEnabled(Marker marker) {
        return delegate.isInfoEnabled(MarkerAdapter.unwrap(marker));
    }

    @Override
    public boolean isWarnEnabled() {
        return delegate.isWarnEnabled();
    }

    @Override
    public boolean isWarnEnabled(Marker marker) {
        return delegate.isWarnEnabled(MarkerAdapter.unwrap(marker));
    }

    @Override
    public boolean isErrorEnabled() {
        return delegate.isErrorEnabled();
    }

    @Override
    public boolean isErrorEnabled(Marker marker) {
        return delegate.isErrorEnabled(MarkerAdapter.unwrap(marker));
    }
}

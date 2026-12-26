/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.functions.utils;

import java.util.Objects;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.functions.WindowConfig;

public class WindowConfigUtils {

    public static final long DEFAULT_MAX_LAG_MS = 0; // no lag
    public static final long DEFAULT_WATERMARK_EVENT_INTERVAL_MS = 1000; // 1s

    public static void validate(WindowConfig windowConfig) {
        if (windowConfig.getWindowLengthDurationMs() == null && windowConfig.getWindowLengthCount() == null) {
            throw new IllegalArgumentException("Window length is not specified");
        }

        if (windowConfig.getWindowLengthDurationMs() != null && windowConfig.getWindowLengthCount() != null) {
            throw new IllegalArgumentException(
                    "Window length for time and count are set! Please set one or the other.");
        }

        if (windowConfig.getWindowLengthCount() != null) {
            if (windowConfig.getWindowLengthCount() <= 0) {
                throw new IllegalArgumentException(
                        "Window length must be positive [" + windowConfig.getWindowLengthCount() + "]");
            }
        }

        if (windowConfig.getWindowLengthDurationMs() != null) {
            if (windowConfig.getWindowLengthDurationMs() <= 0) {
                throw new IllegalArgumentException(
                        "Window length must be positive [" + windowConfig.getWindowLengthDurationMs() + "]");
            }
        }

        if (windowConfig.getSlidingIntervalCount() != null) {
            if (windowConfig.getSlidingIntervalCount() <= 0) {
                throw new IllegalArgumentException(
                        "Sliding interval must be positive [" + windowConfig.getSlidingIntervalCount() + "]");
            }
        }

        if (windowConfig.getSlidingIntervalDurationMs() != null) {
            if (windowConfig.getSlidingIntervalDurationMs() <= 0) {
                throw new IllegalArgumentException(
                        "Sliding interval must be positive [" + windowConfig.getSlidingIntervalDurationMs() + "]");
            }
        }

        if (windowConfig.getTimestampExtractorClassName() != null) {
            if (windowConfig.getMaxLagMs() != null) {
                if (windowConfig.getMaxLagMs() < 0) {
                    throw new IllegalArgumentException(
                            "Lag duration must be positive [" + windowConfig.getMaxLagMs() + "]");
                }
            }
            if (windowConfig.getWatermarkEmitIntervalMs() != null) {
                if (windowConfig.getWatermarkEmitIntervalMs() <= 0) {
                    throw new IllegalArgumentException(
                            "Watermark interval must be positive [" + windowConfig.getWatermarkEmitIntervalMs() + "]");
                }
            }
        }
    }

    public static void inferMissingArguments(WindowConfig windowConfig) {
        if (windowConfig.getWindowLengthDurationMs() != null && windowConfig.getSlidingIntervalDurationMs() == null) {
            windowConfig.setSlidingIntervalDurationMs(windowConfig.getWindowLengthDurationMs());
        }

        if (windowConfig.getWindowLengthCount() != null && windowConfig.getSlidingIntervalCount() == null) {
            windowConfig.setSlidingIntervalCount(windowConfig.getWindowLengthCount());
        }

        if (windowConfig.getTimestampExtractorClassName() != null) {
            if (windowConfig.getMaxLagMs() == null) {
                windowConfig.setMaxLagMs(DEFAULT_MAX_LAG_MS);
            }
            if (windowConfig.getWatermarkEmitIntervalMs() == null) {
                windowConfig.setWatermarkEmitIntervalMs(DEFAULT_WATERMARK_EVENT_INTERVAL_MS);
            }
        }
    }

    /**
     * Applies an update to the window settings of a registered function. Settings that the update does not give keep
     * their registered values.
     */
    public static WindowConfig merge(WindowConfig existing, WindowConfig update) {
        if (existing == null) {
            return update;
        }
        // The count and the duration exclude each other, so a new length or sliding interval replaces both types.
        boolean newLength = update.getWindowLengthCount() != null || update.getWindowLengthDurationMs() != null;
        boolean newInterval = update.getSlidingIntervalCount() != null || update.getSlidingIntervalDurationMs() != null;
        WindowConfig length = newLength ? update : existing;
        WindowConfig merged = new WindowConfig()
                .setWindowLengthCount(length.getWindowLengthCount())
                .setWindowLengthDurationMs(length.getWindowLengthDurationMs())
                .setLateDataTopic(StringUtils.defaultIfEmpty(
                        update.getLateDataTopic(), existing.getLateDataTopic()))
                .setMaxLagMs(ObjectUtils.getIfNull(update.getMaxLagMs(), existing.getMaxLagMs()))
                .setWatermarkEmitIntervalMs(ObjectUtils.getIfNull(
                        update.getWatermarkEmitIntervalMs(), existing.getWatermarkEmitIntervalMs()))
                .setTimestampExtractorClassName(StringUtils.defaultIfEmpty(
                        update.getTimestampExtractorClassName(), existing.getTimestampExtractorClassName()))
                // These two are always derived from the function config, so an update cannot set them.
                .setActualWindowFunctionClassName(existing.getActualWindowFunctionClassName())
                .setProcessingGuarantees(existing.getProcessingGuarantees());

        boolean sameType = (merged.getWindowLengthCount() == null) == (existing.getWindowLengthCount() == null);
        if (newInterval) {
            // A count window ignores a duration interval, so it would silently become a tumbling window.
            if (!newLength && merged.getWindowLengthCount() != null && update.getSlidingIntervalCount() == null) {
                throw new IllegalArgumentException("The registered window length is a count ["
                        + merged.getWindowLengthCount() + "], so the function would ignore the sliding interval "
                        + "duration. Please set the sliding interval count, or set the window length duration too.");
            }
            merged.setSlidingIntervalCount(update.getSlidingIntervalCount());
            merged.setSlidingIntervalDurationMs(update.getSlidingIntervalDurationMs());
        } else if (sameType) {
            merged.setSlidingIntervalCount(keepSlidingInterval(existing.getSlidingIntervalCount(),
                    existing.getWindowLengthCount(), merged.getWindowLengthCount()));
            merged.setSlidingIntervalDurationMs(keepSlidingInterval(existing.getSlidingIntervalDurationMs(),
                    existing.getWindowLengthDurationMs(), merged.getWindowLengthDurationMs()));
            if (hasGaps(merged) && !hasGaps(existing)) {
                throw new IllegalArgumentException("The new window length is smaller than the registered sliding "
                        + "interval [" + ObjectUtils.<Number>getIfNull(merged.getSlidingIntervalCount(),
                        merged.getSlidingIntervalDurationMs()) + "], so the function would not receive all messages. "
                        + "Please set the sliding interval too.");
            }
        }
        return merged;
    }

    /**
     * Returns whether the window slides by more than its length, which leaves messages between the windows that the
     * function never receives. The function uses the count interval when both intervals are set.
     */
    private static boolean hasGaps(WindowConfig config) {
        if (config.getSlidingIntervalCount() != null) {
            return config.getWindowLengthCount() != null
                    && config.getSlidingIntervalCount() > config.getWindowLengthCount();
        }
        return config.getWindowLengthDurationMs() != null && config.getSlidingIntervalDurationMs() != null
                && config.getSlidingIntervalDurationMs() > config.getWindowLengthDurationMs();
    }

    /**
     * Returns the registered sliding interval, or the new window length for a tumbling window, so that it stays one.
     * The interval of a tumbling window is stored as its length even when it was not given at registration.
     */
    private static <T> T keepSlidingInterval(T interval, T existingLength, T newLength) {
        return Objects.equals(interval, existingLength) ? newLength : interval;
    }
}

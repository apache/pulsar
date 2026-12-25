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
package org.apache.pulsar.testclient;

import java.util.concurrent.TimeUnit;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.TypeConversionException;

/**
 * Converts the {@code --test-duration} option (in seconds) and rejects values that cannot be converted to
 * nanoseconds (or milliseconds) without overflowing a {@code long}, which would otherwise end the test immediately
 * or make it fail with an unrelated error. The limit leaves half of the {@code long} range as headroom for the
 * {@link System#nanoTime()} value that the deadline is added to. Values <= 0 are accepted: they mean "run until
 * stopped".
 */
public class TestDurationConverter implements ITypeConverter<Long> {
    static final long MAX_TEST_DURATION_SECONDS = (Long.MAX_VALUE / 2) / TimeUnit.SECONDS.toNanos(1);

    @Override
    public Long convert(String value) {
        final long seconds;
        try {
            seconds = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new TypeConversionException("'" + value + "' is not a long");
        }
        if (seconds > MAX_TEST_DURATION_SECONDS) {
            throw new TypeConversionException("the test duration must be <= " + MAX_TEST_DURATION_SECONDS
                    + " seconds (found " + value + ")");
        }
        return seconds;
    }
}

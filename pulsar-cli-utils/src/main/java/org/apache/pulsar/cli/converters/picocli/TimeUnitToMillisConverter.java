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
package org.apache.pulsar.cli.converters.picocli;

import java.util.concurrent.TimeUnit;
import org.apache.pulsar.cli.converters.RelativeTimeUtil;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.TypeConversionException;

public class TimeUnitToMillisConverter implements ITypeConverter<Long> {
    @Override
    public Long convert(String value) throws Exception {
        try {
            long seconds = RelativeTimeUtil.parseRelativeTimeInSeconds(value);
            return Math.multiplyExact(seconds, TimeUnit.SECONDS.toMillis(1));
        } catch (ArithmeticException e) {
            throw new TypeConversionException("time '" + value + "' overflows the millisecond range");
        } catch (Exception e) {
            throw new TypeConversionException(e.getMessage());
        }
    }
}

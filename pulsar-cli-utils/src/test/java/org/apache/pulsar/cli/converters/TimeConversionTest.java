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
package org.apache.pulsar.cli.converters;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.cli.converters.picocli.TimeUnitToMillisConverter;
import org.apache.pulsar.cli.converters.picocli.TimeUnitToSecondsConverter;
import org.apache.pulsar.cli.converters.picocli.TimeUnitToSecondsIntegerConverter;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine.TypeConversionException;

public class TimeConversionTest {

    @DataProvider
    public static Object[][] successfulRelativeTimeUtilTestCases() {
        return new Object[][] {
                {"-1", -1L},
                {"7", 7L},
                {"100", 100L}, // No time unit, assuming seconds
                {"3s", 3L},
                {"3S", 3L},
                {"10s", 10L},
                {"1m", 60L},
                {"5m", TimeUnit.MINUTES.toSeconds(5L)},
                {"5M", TimeUnit.MINUTES.toSeconds(5L)},
                {"7h", TimeUnit.HOURS.toSeconds(7L)},
                {"7H", TimeUnit.HOURS.toSeconds(7L)},
                {"9d", TimeUnit.DAYS.toSeconds(9L)},
                {"9D", TimeUnit.DAYS.toSeconds(9L)},
                {"1w", 604800L},
                {"3W", 7 * TimeUnit.DAYS.toSeconds(3L)},
                {"11y", 365 * TimeUnit.DAYS.toSeconds(11L)},
                {"11Y", 365 * TimeUnit.DAYS.toSeconds(11L)},
                {"-5m", -TimeUnit.MINUTES.toSeconds(5L)}
        };
    }

    @Test(dataProvider = "successfulRelativeTimeUtilTestCases")
    public void testSuccessfulRelativeTimeUtilParsing(String input, long expected) {
        assertEquals(RelativeTimeUtil.parseRelativeTimeInSeconds(input), expected);
    }

    @Test(dataProvider = "successfulRelativeTimeUtilTestCases")
    public void testSuccessfulTimeUnitToSecondsConverter(String input, long expected) throws Exception {
        TimeUnitToSecondsConverter secondsConverter = new TimeUnitToSecondsConverter();
        assertEquals(secondsConverter.convert(input), Long.valueOf(expected));
    }

    @DataProvider
    public static Object[][] secondsConversionUnits() {
        return new Object[][] {
                {"m", TimeUnit.MINUTES.toSeconds(1)},
                {"h", TimeUnit.HOURS.toSeconds(1)},
                {"d", TimeUnit.DAYS.toSeconds(1)},
                {"w", TimeUnit.DAYS.toSeconds(7)},
                {"y", TimeUnit.DAYS.toSeconds(365)}
        };
    }

    @Test(dataProvider = "secondsConversionUnits")
    public void testTimeUnitToSecondsConverterBounds(String unit, long secondsPerUnit) throws Exception {
        TimeUnitToSecondsConverter converter = new TimeUnitToSecondsConverter();
        long max = Long.MAX_VALUE / secondsPerUnit;
        long min = Long.MIN_VALUE / secondsPerUnit;
        assertEquals(converter.convert(max + unit), Long.valueOf(max * secondsPerUnit));
        assertEquals(converter.convert(min + unit), Long.valueOf(min * secondsPerUnit));
        assertThrows(TypeConversionException.class, () -> converter.convert((max + 1) + unit));
        assertThrows(TypeConversionException.class, () -> converter.convert((min - 1) + unit));
    }

    @Test(dataProvider = "successfulRelativeTimeUtilTestCases")
    public void testSuccessfulTimeUnitToSecondsIntegerConverter(String input, long expected) throws Exception {
        TimeUnitToSecondsIntegerConverter converter = new TimeUnitToSecondsIntegerConverter();
        assertEquals(converter.convert(input), Integer.valueOf(Math.toIntExact(expected)));
    }

    @Test
    public void testTimeUnitToSecondsIntegerConverterBounds() throws Exception {
        TimeUnitToSecondsIntegerConverter converter = new TimeUnitToSecondsIntegerConverter();
        assertEquals(converter.convert("2147483647s"), Integer.valueOf(Integer.MAX_VALUE));
        assertEquals(converter.convert("-2147483648s"), Integer.valueOf(Integer.MIN_VALUE));
        // These do not fit in an int: (int) 2147483648L is Integer.MIN_VALUE and (int) 4294967296L is 0.
        assertThrows(TypeConversionException.class, () -> converter.convert("2147483648s"));
        assertThrows(TypeConversionException.class, () -> converter.convert("4294967296s"));
        assertThrows(TypeConversionException.class, () -> converter.convert("-2147483649s"));
        // 4000000000 minutes is far beyond the int range in seconds.
        assertThrows(TypeConversionException.class, () -> converter.convert("4000000000m"));
    }

    @Test(dataProvider = "successfulRelativeTimeUtilTestCases")
    public void testSuccessfulTimeUnitToMillisConverter(String input, long expected) throws Exception {
        TimeUnitToMillisConverter millisConverter = new TimeUnitToMillisConverter();
        // We multiply the expected by 1000 to convert the seconds into milliseconds
        assertEquals(millisConverter.convert(input), Long.valueOf(expected * 1000));
    }

    @DataProvider
    public static Object[][] millisConversionBounds() {
        long maxSeconds = Long.MAX_VALUE / 1_000;
        long minSeconds = Long.MIN_VALUE / 1_000;
        return new Object[][] {
                {maxSeconds, maxSeconds + 1},
                {minSeconds, minSeconds - 1}
        };
    }

    @Test(dataProvider = "millisConversionBounds")
    public void testTimeUnitToMillisConverterBounds(long limit, long beyondLimit) throws Exception {
        TimeUnitToMillisConverter converter = new TimeUnitToMillisConverter();
        assertEquals(converter.convert(limit + "s"), Long.valueOf(limit * 1_000));
        assertEquals(new TimeUnitToSecondsConverter().convert(beyondLimit + "s"), Long.valueOf(beyondLimit));
        assertThrows(TypeConversionException.class, () -> converter.convert(beyondLimit + "s"));
    }

    @Test
    public void testFailingParsing() {
        assertThrows(IllegalArgumentException.class,
                () -> RelativeTimeUtil.parseRelativeTimeInSeconds("")); // Empty string
        assertThrows(IllegalArgumentException.class,
                () -> RelativeTimeUtil.parseRelativeTimeInSeconds("s")); // Non-numeric character
        assertThrows(IllegalArgumentException.class,
                () -> RelativeTimeUtil.parseRelativeTimeInSeconds("1z")); // Invalid time unit
        assertThrows(IllegalArgumentException.class,
                () -> RelativeTimeUtil.parseRelativeTimeInSeconds("1.5")); // Floating point number
    }

    @Test
    public void testNsToSeconds() {
        assertEquals(RelativeTimeUtil.nsToSeconds(1_000_000_000), 1.000);
        assertEquals(RelativeTimeUtil.nsToSeconds(1_500_000_000), 1.500);
        assertEquals(RelativeTimeUtil.nsToSeconds(1_555_555_555), 1.556);
    }
}

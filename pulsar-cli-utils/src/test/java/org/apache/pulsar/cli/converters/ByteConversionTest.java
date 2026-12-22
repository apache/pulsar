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
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import org.apache.pulsar.cli.converters.picocli.ByteUnitToIntegerConverter;
import org.apache.pulsar.cli.converters.picocli.ByteUnitToLongConverter;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine.TypeConversionException;

public class ByteConversionTest {

    @DataProvider
    public static Object[][] successfulByteUnitUtilTestCases() {
        return new Object[][] {
                {"4096", 4096L},
                {"1000", 1000L},
                {"100K", 102400L},
                {"100k", 102400L},
                {"100M", 104857600L},
                {"100m", 104857600L},
                {"100G", 107374182400L},
                {"100g", 107374182400L},
                {"100T", 109951162777600L},
                {"100t", 109951162777600L},
        };
    }

    @DataProvider
    public static Object[][] successfulByteUnitIntegerConverterTestCases() {
        return new Object[][] {
                {"4096", 4096},
                {"1000", 1000},
                {"100K", 102400},
                {"100k", 102400},
                {"100M", 104857600},
                {"100m", 104857600},
                {"1G", 1073741824},
                {"1g", 1073741824},
        };
    }

    @DataProvider
    public static Object[][] failingByteUnitUtilTestCases() {
        return new Object[][] {
                {""}, // Empty string
                {"1Z"}, // Invalid size unit
                {"1.5K"}, // Non-integer value
                {"K"} // Missing size value
        };
    }

    @DataProvider
    public static Object[][] overflowingByteUnitUtilTestCases() {
        return new Object[][] {
                {"9007199254740992K"}, // 2^53 * 2^10 = 2^63, wraps to Long.MIN_VALUE
                {"8796093022208M"}, // 2^43 * 2^20 = 2^63
                {"8589934592G"}, // 2^33 * 2^30 = 2^63
                {"8388608T"}, // 2^23 * 2^40 = 2^63, wraps to Long.MIN_VALUE
                {"8388608t"},
                {"16777216T"}, // 2^24 * 2^40 = 2^64, wraps to 0
                {"8388609T"}, // wraps to a negative number
                {"-8388609T"}, // below Long.MIN_VALUE
        };
    }

    @DataProvider
    public static Object[][] boundaryByteUnitUtilTestCases() {
        return new Object[][] {
                {"9007199254740991K", 9007199254740991L * 1024L},
                {"8796093022207M", 8796093022207L * 1024L * 1024L},
                {"8589934591G", 8589934591L * 1024L * 1024L * 1024L},
                {"8388607T", 8388607L * 1024L * 1024L * 1024L * 1024L},
                {"-8388608T", Long.MIN_VALUE},
                {"9223372036854775807", Long.MAX_VALUE},
        };
    }

    @DataProvider
    public static Object[][] overflowingByteUnitIntegerConverterTestCases() {
        return new Object[][] {
                {"2G"},
                {"2g"},
                {"100G"},
                {"100T"},
                {"16777216T"}, // 2^64 wraps to 0 in a long, which would pass Math.toIntExact
        };
    }

    @Test(dataProvider = "successfulByteUnitUtilTestCases")
    public void testSuccessfulByteUnitUtilConversion(String input, long expected) {
        assertEquals(ByteUnitUtil.validateSizeString(input), expected);
    }

    @Test(dataProvider = "successfulByteUnitUtilTestCases")
    public void testSuccessfulByteUnitToLongConverter(String input, long expected) throws Exception{
        ByteUnitToLongConverter converter = new ByteUnitToLongConverter();
        assertEquals(converter.convert(input), Long.valueOf(expected));
    }

    @Test(dataProvider = "successfulByteUnitIntegerConverterTestCases")
    public void testSuccessfulByteUnitIntegerConverter(String input, int expected) throws Exception {
        ByteUnitToIntegerConverter converter = new ByteUnitToIntegerConverter();
        assertEquals(converter.convert(input), Integer.valueOf(expected));
    }

    @Test(dataProvider = "failingByteUnitUtilTestCases")
    public void testFailedByteUnitUtilConversion(String input) {
        assertThrows(IllegalArgumentException.class, () -> ByteUnitUtil.validateSizeString(input));
    }

    @Test(dataProvider = "failingByteUnitUtilTestCases")
    public void testFailedByteUnitToLongConverter(String input) {
        ByteUnitToLongConverter converter = new ByteUnitToLongConverter();
        assertThrows(TypeConversionException.class, () -> converter.convert(input));
    }

    @Test(dataProvider = "failingByteUnitUtilTestCases")
    public void testFailedByteUnitIntegerConverter(String input) {
        ByteUnitToIntegerConverter converter = new ByteUnitToIntegerConverter();
        assertThrows(TypeConversionException.class, () -> converter.convert(input));
    }

    @Test(dataProvider = "overflowingByteUnitUtilTestCases")
    public void testOverflowingByteUnitUtilConversion(String input) {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class,
                () -> ByteUnitUtil.validateSizeString(input));
        assertTrue(e.getMessage().contains("'" + input + "'"), e.getMessage());
    }

    @Test(dataProvider = "overflowingByteUnitUtilTestCases")
    public void testOverflowingByteUnitToLongConverter(String input) {
        ByteUnitToLongConverter converter = new ByteUnitToLongConverter();
        assertThrows(TypeConversionException.class, () -> converter.convert(input));
    }

    @Test(dataProvider = "boundaryByteUnitUtilTestCases")
    public void testBoundaryByteUnitUtilConversion(String input, long expected) {
        assertEquals(ByteUnitUtil.validateSizeString(input), expected);
    }

    @Test(dataProvider = "overflowingByteUnitIntegerConverterTestCases")
    public void testOverflowingByteUnitIntegerConverter(String input) {
        ByteUnitToIntegerConverter converter = new ByteUnitToIntegerConverter();
        assertThrows(TypeConversionException.class, () -> converter.convert(input));
    }
}

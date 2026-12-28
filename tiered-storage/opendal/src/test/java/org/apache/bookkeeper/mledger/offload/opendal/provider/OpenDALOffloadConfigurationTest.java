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
package org.apache.bookkeeper.mledger.offload.opendal.provider;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.testng.annotations.Test;

public class OpenDALOffloadConfigurationTest {

    @Test
    public void testDriverSupport() {
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-s3"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-gcs"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-azblob"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-oss"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-cos"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-fs"));
        assertTrue(OpenDALOffloadConfiguration.isDriverSupported("opendal-memory"));
        assertFalse(OpenDALOffloadConfiguration.isDriverSupported(""));
        assertFalse(OpenDALOffloadConfiguration.isDriverSupported(null));
        assertFalse(OpenDALOffloadConfiguration.isDriverSupported("aws-s3"));
        assertFalse(OpenDALOffloadConfiguration.isDriverSupported("google-cloud-storage"));
    }

    @Test
    public void testS3CompatibilityMappingAndPassThroughOverrides() {
        Map<String, String> props = new HashMap<>();
        props.put(OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_S3);
        props.put("s3ManagedLedgerOffloadBucket", "my-bucket");
        props.put("s3ManagedLedgerOffloadRegion", "us-west-2");
        props.put("s3ManagedLedgerOffloadServiceEndpoint", "https://s3.example.com");
        props.put(OpenDALOffloadConfiguration.S3_ID_FIELD, "ak");
        props.put(OpenDALOffloadConfiguration.S3_SECRET_FIELD, "sk");
        props.put(OpenDALOffloadConfiguration.S3_ROLE_FIELD, "arn:aws:iam::123456789012:role/test");
        props.put(OpenDALOffloadConfiguration.S3_ROLE_SESSION_NAME_FIELD, "pulsar-session");
        props.put("opendal.enable_virtual_host_style", "true");
        props.put("managedLedgerOffloadOpendal.root", "/pulsar-prefix");
        props.put(OpenDALOffloadConfiguration.WRITE_CONCURRENCY_KEY, "4");

        OpenDALOffloadConfiguration cfg = OpenDALOffloadConfiguration.create(props);
        assertEquals(cfg.getScheme(), "s3");
        assertEquals(cfg.getWriteConcurrency(), 4);

        Map<String, String> opConfig = cfg.buildOpenDALConfigMap(null);
        assertEquals(opConfig.get("bucket"), "my-bucket");
        assertEquals(opConfig.get("region"), "us-west-2");
        assertEquals(opConfig.get("endpoint"), "https://s3.example.com");
        assertEquals(opConfig.get("access_key_id"), "ak");
        assertEquals(opConfig.get("secret_access_key"), "sk");
        assertEquals(opConfig.get("role_arn"), "arn:aws:iam::123456789012:role/test");
        assertEquals(opConfig.get("role_session_name"), "pulsar-session");
        assertEquals(opConfig.get("enable_virtual_host_style"), "true");
        assertEquals(opConfig.get("root"), "/pulsar-prefix");

        Map<String, String> overridden = cfg.buildOpenDALConfigMap("other-bucket");
        assertEquals(overridden.get("bucket"), "other-bucket");
    }

    @Test
    public void testGcsAndAzblobMappings() {
        OpenDALOffloadConfiguration gcs = OpenDALOffloadConfiguration.create(Map.of(
                OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_GCS,
                "gcsManagedLedgerOffloadBucket", "gcs-bucket",
                OpenDALOffloadConfiguration.GCS_ACCOUNT_KEY_FILE_FIELD, "/etc/pulsar/gcs.json"
        ));
        assertEquals(gcs.getScheme(), "gcs");
        Map<String, String> gcsMap = gcs.buildOpenDALConfigMap(null);
        assertEquals(gcsMap.get("bucket"), "gcs-bucket");
        assertEquals(gcsMap.get("credential_path"), "/etc/pulsar/gcs.json");

        OpenDALOffloadConfiguration az = OpenDALOffloadConfiguration.create(Map.of(
                OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_AZBLOB,
                "managedLedgerOffloadBucket", "az-container",
                "opendal.account_name", "acct",
                "opendal.account_key", "key"
        ));
        assertEquals(az.getScheme(), "azblob");
        Map<String, String> azMap = az.buildOpenDALConfigMap("override-container");
        assertEquals(azMap.get("container"), "override-container");
        assertEquals(azMap.get("account_name"), "acct");
        assertEquals(azMap.get("account_key"), "key");
    }

    @Test
    public void testValidationErrors() {
        OpenDALOffloadConfiguration missingScheme = OpenDALOffloadConfiguration.create(Map.of(
                OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL
        ));
        expectThrows(IllegalArgumentException.class, missingScheme::getScheme);

        OpenDALOffloadConfiguration mem = OpenDALOffloadConfiguration.create(Map.of(
                OpenDALOffloadConfiguration.DRIVER_KEY, OpenDALOffloadConfiguration.DRIVER_OPENDAL_MEMORY
        ));
        expectThrows(IllegalArgumentException.class, () -> mem.createDiagnosticOperator(Duration.ZERO));
        expectThrows(IllegalArgumentException.class, () -> mem.createDiagnosticOperator(Duration.ofSeconds(-1)));
    }
}

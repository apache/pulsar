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

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.Operator;
import org.apache.opendal.layer.RetryLayer;
import org.apache.opendal.layer.TimeoutLayer;

/**
 * Configuration holder and OpenDAL Operator factory for Pulsar tiered storage.
 *
 * <p>Supports the generic {@code opendal} driver (with {@code opendal.scheme} or
 * {@code managedLedgerOffloadOpendalScheme}) as well as convenience aliases
 * ({@code opendal-s3}, {@code opendal-gcs}, {@code opendal-azblob}, {@code opendal-oss},
 * {@code opendal-fs}, {@code opendal-memory}) that map Pulsar's existing offload properties
 * to OpenDAL backend configuration.
 */
public class OpenDALOffloadConfiguration {

    public static final String DRIVER_KEY = "managedLedgerOffloadDriver";
    public static final String DRIVER_OPENDAL = "opendal";
    public static final String DRIVER_OPENDAL_S3 = "opendal-s3";
    public static final String DRIVER_OPENDAL_GCS = "opendal-gcs";
    public static final String DRIVER_OPENDAL_AZBLOB = "opendal-azblob";
    public static final String DRIVER_OPENDAL_OSS = "opendal-oss";
    public static final String DRIVER_OPENDAL_FS = "opendal-fs";
    public static final String DRIVER_OPENDAL_MEMORY = "opendal-memory";

    public static final String OPENDAL_SCHEME_KEY = "managedLedgerOffloadOpendalScheme";
    public static final String OPENDAL_PROP_PREFIX = "managedLedgerOffloadOpendal.";
    public static final String SHORT_OPENDAL_PROP_PREFIX = "opendal.";
    public static final String WRITE_CONCURRENCY_KEY = "managedLedgerOffloadOpendalWriteConcurrency";

    public static final String METADATA_FIELD_BUCKET = "bucket";
    public static final String METADATA_FIELD_REGION = "region";
    public static final String METADATA_FIELD_ENDPOINT = "serviceEndpoint";
    public static final String METADATA_FIELD_SCHEME = "scheme";
    public static final String METADATA_FIELD_ROOT = "root";

    public static final String OFFLOADER_PROPERTY_PREFIX = "managedLedgerOffload";
    public static final String MAX_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC = "maxOffloadSegmentRolloverTimeInSeconds";
    public static final String MIN_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC = "minOffloadSegmentRolloverTimeInSeconds";
    public static final String MAX_OFFLOAD_SEGMENT_SIZE_IN_BYTES = "maxOffloadSegmentSizeInBytes";
    public static final long DEFAULT_MAX_SEGMENT_TIME_IN_SECOND = 600;
    public static final long DEFAULT_MIN_SEGMENT_TIME_IN_SECOND = 0;
    public static final long DEFAULT_MAX_SEGMENT_SIZE_IN_BYTES = 1024L * 1024L * 1024L;

    public static final String GCS_ACCOUNT_KEY_FILE_FIELD = "gcsManagedLedgerOffloadServiceAccountKeyFile";
    public static final String S3_ID_FIELD = "s3ManagedLedgerOffloadCredentialId";
    public static final String S3_SECRET_FIELD = "s3ManagedLedgerOffloadCredentialSecret";
    public static final String S3_ROLE_FIELD = "s3ManagedLedgerOffloadRole";
    public static final String S3_ROLE_SESSION_NAME_FIELD = "s3ManagedLedgerOffloadRoleSessionName";

    private static final int MB = 1024 * 1024;
    private static final Set<String> SUPPORTED_DRIVERS = Set.of(
            DRIVER_OPENDAL,
            DRIVER_OPENDAL_S3,
            DRIVER_OPENDAL_GCS,
            DRIVER_OPENDAL_AZBLOB,
            DRIVER_OPENDAL_OSS,
            DRIVER_OPENDAL_FS,
            DRIVER_OPENDAL_MEMORY
    );

    @Getter
    private final Map<String, String> configProperties;

    public OpenDALOffloadConfiguration(Map<String, String> configProperties) {
        if (configProperties == null) {
            throw new IllegalArgumentException("configProperties cannot be null");
        }
        this.configProperties = new HashMap<>(configProperties);
    }

    public static OpenDALOffloadConfiguration create(Properties props) {
        Map<String, String> map = props.entrySet().stream()
                .collect(Collectors.toMap(
                        e -> e.getKey().toString(),
                        e -> e.getValue().toString(),
                        (a, b) -> b,
                        HashMap::new));
        return new OpenDALOffloadConfiguration(map);
    }

    public static OpenDALOffloadConfiguration create(Map<String, String> props) {
        return new OpenDALOffloadConfiguration(props);
    }

    public static boolean isDriverSupported(String driverName) {
        if (StringUtils.isBlank(driverName)) {
            return false;
        }
        String normalized = driverName.trim().toLowerCase(Locale.ROOT);
        return SUPPORTED_DRIVERS.contains(normalized) || normalized.startsWith("opendal-");
    }

    public String getDriver() {
        return configProperties.getOrDefault(DRIVER_KEY, DRIVER_OPENDAL).trim();
    }

    public String getScheme() {
        String driver = getDriver().toLowerCase(Locale.ROOT);
        if (driver.startsWith("opendal-") && driver.length() > "opendal-".length()) {
            return driver.substring("opendal-".length());
        }
        String explicit = firstNonBlank(
                configProperties.get(OPENDAL_SCHEME_KEY),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "scheme"),
                configProperties.get(OPENDAL_PROP_PREFIX + "scheme"));
        if (StringUtils.isBlank(explicit)) {
            throw new IllegalArgumentException(
                    "OpenDAL scheme must be configured via '" + OPENDAL_SCHEME_KEY
                            + "' or driver prefix 'opendal-<scheme>'");
        }
        return explicit.trim().toLowerCase(Locale.ROOT);
    }

    public String getBucket() {
        return firstNonBlank(
                configProperties.get("managedLedgerOffloadBucket"),
                configProperties.get("s3ManagedLedgerOffloadBucket"),
                configProperties.get("gcsManagedLedgerOffloadBucket"),
                configProperties.get(OPENDAL_PROP_PREFIX + "bucket"),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "bucket"),
                configProperties.get(OPENDAL_PROP_PREFIX + "container"),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "container"));
    }

    public String getRegion() {
        return firstNonBlank(
                configProperties.get("managedLedgerOffloadRegion"),
                configProperties.get("s3ManagedLedgerOffloadRegion"),
                configProperties.get("gcsManagedLedgerOffloadRegion"),
                configProperties.get(OPENDAL_PROP_PREFIX + "region"),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "region"));
    }

    public String getServiceEndpoint() {
        return firstNonBlank(
                configProperties.get("managedLedgerOffloadServiceEndpoint"),
                configProperties.get("s3ManagedLedgerOffloadServiceEndpoint"),
                configProperties.get(OPENDAL_PROP_PREFIX + "endpoint"),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "endpoint"));
    }

    public String getRoot() {
        return firstNonBlank(
                configProperties.get(OPENDAL_PROP_PREFIX + "root"),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "root"));
    }

    public int getMaxBlockSizeInBytes() {
        String val = firstNonBlank(
                configProperties.get("managedLedgerOffloadMaxBlockSizeInBytes"),
                configProperties.get("s3ManagedLedgerOffloadMaxBlockSizeInBytes"),
                configProperties.get("gcsManagedLedgerOffloadMaxBlockSizeInBytes"));
        return val != null ? Integer.parseInt(val) : 64 * MB;
    }

    public int getMinBlockSizeInBytes() {
        String val = firstNonBlank(
                configProperties.get("managedLedgerOffloadMinBlockSizeInBytes"),
                configProperties.get("s3ManagedLedgerOffloadMinBlockSizeInBytes"),
                configProperties.get("gcsManagedLedgerOffloadMinBlockSizeInBytes"));
        return val != null ? Integer.parseInt(val) : 5 * MB;
    }

    public int getReadBufferSizeInBytes() {
        String val = firstNonBlank(
                configProperties.get("managedLedgerOffloadReadBufferSizeInBytes"),
                configProperties.get("s3ManagedLedgerOffloadReadBufferSizeInBytes"),
                configProperties.get("gcsManagedLedgerOffloadReadBufferSizeInBytes"));
        return val != null ? Integer.parseInt(val) : MB;
    }

    public int getWriteBufferSizeInBytes() {
        String val = firstNonBlank(
                configProperties.get("managedLedgerOffloadWriteBufferSizeInBytes"),
                configProperties.get("s3ManagedLedgerOffloadWriteBufferSizeInBytes"),
                configProperties.get("gcsManagedLedgerOffloadWriteBufferSizeInBytes"));
        return val != null ? Integer.parseInt(val) : 10 * MB;
    }

    public int getWriteConcurrency() {
        String val = firstNonBlank(
                configProperties.get(WRITE_CONCURRENCY_KEY),
                configProperties.get(SHORT_OPENDAL_PROP_PREFIX + "writeConcurrency"));
        return val != null ? Math.max(1, Integer.parseInt(val)) : 1;
    }

    public long getMaxSegmentTimeInSecond() {
        String val = configProperties.get(MAX_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC);
        return val != null ? Long.parseLong(val) : DEFAULT_MAX_SEGMENT_TIME_IN_SECOND;
    }

    public long getMinSegmentTimeInSecond() {
        String val = configProperties.get(MIN_OFFLOAD_SEGMENT_ROLLOVER_TIME_SEC);
        return val != null ? Long.parseLong(val) : DEFAULT_MIN_SEGMENT_TIME_IN_SECOND;
    }

    public long getMaxSegmentSizeInBytes() {
        String val = configProperties.get(MAX_OFFLOAD_SEGMENT_SIZE_IN_BYTES);
        return val != null ? Long.parseLong(val) : DEFAULT_MAX_SEGMENT_SIZE_IN_BYTES;
    }

    public Map<String, String> getOffloadDriverMetadata() {
        Map<String, String> meta = new HashMap<>();
        meta.put(DRIVER_KEY, getDriver());
        meta.put(METADATA_FIELD_SCHEME, getScheme());
        meta.put(METADATA_FIELD_BUCKET, getBucket() != null ? getBucket() : "");
        meta.put(METADATA_FIELD_REGION, getRegion() != null ? getRegion() : "");
        meta.put(METADATA_FIELD_ENDPOINT, getServiceEndpoint() != null ? getServiceEndpoint() : "");
        if (getRoot() != null) {
            meta.put(METADATA_FIELD_ROOT, getRoot());
        }
        return Collections.unmodifiableMap(meta);
    }

    /**
     * Build the OpenDAL configuration map for the configured scheme, applying
     * Pulsar compatibility mappings first and allowing explicit {@code opendal.*}
     * properties to override them.
     */
    public Map<String, String> buildOpenDALConfigMap(String bucketOverride) {
        String scheme = getScheme();
        Map<String, String> map = new HashMap<>();

        String bucket = StringUtils.isNotBlank(bucketOverride) ? bucketOverride : getBucket();
        String region = getRegion();
        String endpoint = getServiceEndpoint();

        switch (scheme) {
            case "s3":
                putIfNotBlank(map, "bucket", bucket);
                putIfNotBlank(map, "region", region);
                putIfNotBlank(map, "endpoint", endpoint);
                putIfNotBlank(map, "access_key_id", configProperties.get(S3_ID_FIELD));
                putIfNotBlank(map, "secret_access_key", configProperties.get(S3_SECRET_FIELD));
                putIfNotBlank(map, "role_arn", configProperties.get(S3_ROLE_FIELD));
                putIfNotBlank(map, "role_session_name", configProperties.get(S3_ROLE_SESSION_NAME_FIELD));
                break;
            case "gcs":
                putIfNotBlank(map, "bucket", bucket);
                putIfNotBlank(map, "endpoint", endpoint);
                putIfNotBlank(map, "credential_path", configProperties.get(GCS_ACCOUNT_KEY_FILE_FIELD));
                break;
            case "azblob":
                putIfNotBlank(map, "container", bucket);
                putIfNotBlank(map, "endpoint", endpoint);
                putIfNotBlank(map, "account_name", System.getenv("AZURE_STORAGE_ACCOUNT"));
                putIfNotBlank(map, "account_key", System.getenv("AZURE_STORAGE_ACCESS_KEY"));
                break;
            case "oss":
                putIfNotBlank(map, "bucket", bucket);
                putIfNotBlank(map, "endpoint", endpoint);
                putIfNotBlank(map, "access_key_id", configProperties.get(S3_ID_FIELD));
                putIfNotBlank(map, "secret_access_key", configProperties.get(S3_SECRET_FIELD));
                break;
            case "fs":
                putIfNotBlank(map, "root", firstNonBlank(getRoot(), bucket));
                break;
            default:
                putIfNotBlank(map, "bucket", bucket);
                putIfNotBlank(map, "region", region);
                putIfNotBlank(map, "endpoint", endpoint);
                break;
        }

        // Pass through explicit opendal.* / managedLedgerOffloadOpendal.* options.
        for (Map.Entry<String, String> entry : configProperties.entrySet()) {
            String key = entry.getKey();
            String opendalKey = null;
            if (key.startsWith(OPENDAL_PROP_PREFIX)) {
                opendalKey = key.substring(OPENDAL_PROP_PREFIX.length());
            } else if (key.startsWith(SHORT_OPENDAL_PROP_PREFIX)) {
                opendalKey = key.substring(SHORT_OPENDAL_PROP_PREFIX.length());
            }
            if (opendalKey != null && !opendalKey.isEmpty()
                    && !"scheme".equals(opendalKey)
                    && !"writeConcurrency".equals(opendalKey)) {
                map.put(opendalKey, entry.getValue());
            }
        }

        // Re-apply explicit bucket override when reading/deleting from a different bucket in ledger metadata.
        if (StringUtils.isNotBlank(bucketOverride)) {
            if ("azblob".equals(scheme)) {
                map.put("container", bucketOverride);
            } else if ("fs".equals(scheme)) {
                map.put("root", bucketOverride);
            } else {
                map.put("bucket", bucketOverride);
            }
        }

        return map;
    }

    public Operator createOperator() {
        return createOperator(null);
    }

    public Operator createOperator(String bucketOverride) {
        String scheme = getScheme();
        Map<String, String> opConfig = buildOpenDALConfigMap(bucketOverride);
        try (AsyncOperator base = AsyncOperator.of(scheme, opConfig);
             AsyncOperator withTimeout = base.layer(new TimeoutLayer(Duration.ofSeconds(60), Duration.ofSeconds(30)));
             AsyncOperator withRetry = withTimeout.layer(RetryLayer.builder()
                     .maxTimes(5)
                     .jitter(true)
                     .build())) {
            return withRetry.blocking();
        }
    }

    /**
     * Create a short-lived diagnostic operator with a bounded deadline and no retries.
     */
    public Operator createDiagnosticOperator(Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("Storage check timeout must be positive");
        }
        String scheme = getScheme();
        Map<String, String> opConfig = buildOpenDALConfigMap(null);
        try (AsyncOperator base = AsyncOperator.of(scheme, opConfig);
             AsyncOperator withTimeout = base.layer(new TimeoutLayer(timeout, timeout))) {
            return withTimeout.blocking();
        }
    }

    private static void putIfNotBlank(Map<String, String> map, String key, String value) {
        if (StringUtils.isNotBlank(value)) {
            map.put(key, value);
        }
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (StringUtils.isNotBlank(v)) {
                return v;
            }
        }
        return null;
    }
}

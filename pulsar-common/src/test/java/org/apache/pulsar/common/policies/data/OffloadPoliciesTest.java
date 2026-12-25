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
package org.apache.pulsar.common.policies.data;

import static org.apache.pulsar.common.policies.data.OffloadPoliciesImpl.EXTRA_CONFIG_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import java.io.DataInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Offload policies configuration test.
 */
public class OffloadPoliciesTest {

    private static final int M = 1024 * 1024;
    private static final long MIN = 1000 * 60;

    private final String offloadersDirectory = "./test-offloader-directory";
    private final Integer managedLedgerOffloadMaxThreads = 10;
    private final Integer managedLedgerOffloadPrefetchRounds = 5;
    private final Long offloadThresholdInBytes = 0L;
    private final Long offloadThresholdInSeconds = 100L;
    private final Long offloadDeletionLagInMillis = 5 * MIN;

    @Test
    public void testS3Configuration() {
        final String driver = "aws-s3";
        final String region = "test-region";
        final String bucket = "test-bucket";
        final String role = "test-role";
        final String roleSessionName = "test-role-session-name";
        final String credentialId = "test-credential-id";
        final String credentialSecret = "test-credential-secret";
        final String endPoint = "test-endpoint";
        final Integer maxBlockSizeInBytes = 5 * M;
        final Integer readBufferSizeInBytes = 2 * M;
        final Long offloadThresholdInBytes = 10L * M;
        final Long offloadThresholdInSeconds = 1000L;
        final Long offloadDeletionLagInMillis = 5L * MIN;

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create(
                driver,
                region,
                bucket,
                endPoint,
                role,
                roleSessionName,
                credentialId,
                credentialSecret,
                maxBlockSizeInBytes,
                readBufferSizeInBytes,
                offloadThresholdInBytes,
                offloadThresholdInSeconds,
                offloadDeletionLagInMillis,
                OffloadedReadPriority.TIERED_STORAGE_FIRST
        );

        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDriver(), driver);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadRegion(), region);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadBucket(), bucket);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadServiceEndpoint(), endPoint);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadMaxBlockSizeInBytes(), maxBlockSizeInBytes);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadReadBufferSizeInBytes(), readBufferSizeInBytes);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(),
                offloadThresholdInBytes);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(),
                Long.valueOf(offloadDeletionLagInMillis));
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInSeconds(), offloadThresholdInSeconds);
    }

    @Test
    public void testAliyunOssConfiguration() {
        final String driver = "aliyun-oss";
        final String region = "test-region";
        final String bucket = "test-bucket";
        final String role = "test-role";
        final String roleSessionName = "test-role-session-name";
        final String credentialId = "test-credential-id";
        final String credentialSecret = "test-credential-secret";
        final String endPoint = "test-endpoint";
        final Integer maxBlockSizeInBytes = 5 * M;
        final Integer readBufferSizeInBytes = 2 * M;
        final Long offloadThresholdInBytes = 10L * M;
        final Long offloadThresholdInSeconds = 1000L;
        final Long offloadDeletionLagInMillis = 5L * MIN;

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create(
                driver,
                region,
                bucket,
                endPoint,
                role,
                roleSessionName,
                credentialId,
                credentialSecret,
                maxBlockSizeInBytes,
                readBufferSizeInBytes,
                offloadThresholdInBytes,
                offloadThresholdInSeconds,
                offloadDeletionLagInMillis,
                OffloadedReadPriority.TIERED_STORAGE_FIRST
        );

        Assert.assertTrue(offloadPolicies.isS3Driver());
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDriver(), driver);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadRegion(), region);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadBucket(), bucket);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadServiceEndpoint(), endPoint);
        // The CLI create() path must carry the credentials under the s3-prefixed keys the
        // S3-compatible aliyun-oss offloader reads, not silently drop them.
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadCredentialId(), credentialId);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadCredentialSecret(), credentialSecret);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadMaxBlockSizeInBytes(), maxBlockSizeInBytes);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadReadBufferSizeInBytes(), readBufferSizeInBytes);
    }

    @Test
    public void testGcsConfiguration() {
        final String driver = "google-cloud-storage";
        final String region = "test-region";
        final String bucket = "test-bucket";
        final String endPoint = "test-endpoint";
        final String role = "test-role";
        final String roleSessionName = "test-role-session-name";
        final String credentialId = "test-credential-id";
        final String credentialSecret = "test-credential-secret";
        final Integer maxBlockSizeInBytes = 5 * M;
        final Integer readBufferSizeInBytes = 2 * M;
        final Long offloadThresholdInBytes = 0L;
        final Long offloadThresholdInSeconds = 1000L;
        final Long offloadDeletionLagInMillis = 5 * MIN;
        final OffloadedReadPriority readPriority = OffloadedReadPriority.TIERED_STORAGE_FIRST;

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create(
                driver,
                region,
                bucket,
                endPoint,
                role,
                roleSessionName,
                credentialId,
                credentialSecret,
                maxBlockSizeInBytes,
                readBufferSizeInBytes,
                offloadThresholdInBytes,
                offloadThresholdInSeconds,
                offloadDeletionLagInMillis,
                readPriority
        );

        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDriver(), driver);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadRegion(), region);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadBucket(), bucket);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(), maxBlockSizeInBytes);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(), readBufferSizeInBytes);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), offloadThresholdInBytes);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), offloadDeletionLagInMillis);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadedReadPriority(), readPriority);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInSeconds(), offloadThresholdInSeconds);
    }

    @Test
    public void testCreateByProperties() {
        final String s3ManagedLedgerOffloadRegion = "test-s3-region";
        final String s3ManagedLedgerOffloadBucket = "test-s3-bucket";
        final String s3ManagedLedgerOffloadServiceEndpoint = "test-s3-endpoint";
        final Integer s3ManagedLedgerOffloadMaxBlockSizeInBytes = 5 * M;
        final Integer s3ManagedLedgerOffloadReadBufferSizeInBytes = 2 * M;
        final String s3ManagedLedgerOffloadRole = "test-s3-role";
        final String s3ManagedLedgerOffloadRoleSessionName = "test-s3-role-session-name";
        final String s3ManagedLedgerOffloadCredentialId = "test-s3-credential-id";
        final String s3ManagedLedgerOffloadCredentialSecret = "test-s3-credential-secret";

        final String gcsManagedLedgerOffloadRegion = "test-gcs-region";
        final String gcsManagedLedgerOffloadBucket = "test-s3-bucket";
        final Integer gcsManagedLedgerOffloadMaxBlockSizeInBytes = 10 * M;
        final Integer gcsManagedLedgerOffloadReadBufferSizeInBytes = 4 * M;
        final String gcsManagedLedgerOffloadServiceAccountKeyFile = "./gcs_key.json";

        final String fileSystemProfilePath = "test-file-system-path";
        final String fileSystemURI = "tset-system-uri";

        final String driver = "test-driver";
        Properties properties = new Properties();

        properties.setProperty("offloadersDirectory", offloadersDirectory);
        properties.setProperty("managedLedgerOffloadDriver", driver);
        properties.setProperty("managedLedgerOffloadMaxThreads", "" + managedLedgerOffloadMaxThreads);
        properties.setProperty("managedLedgerOffloadPrefetchRounds", "" + managedLedgerOffloadPrefetchRounds);
        properties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", "" + offloadThresholdInBytes);
        properties.setProperty("managedLedgerOffloadThresholdInSeconds", "" + offloadThresholdInSeconds);
        properties.setProperty("managedLedgerOffloadDeletionLagMs", "" + offloadDeletionLagInMillis);

        properties.setProperty("s3ManagedLedgerOffloadRegion", s3ManagedLedgerOffloadRegion);
        properties.setProperty("s3ManagedLedgerOffloadBucket", s3ManagedLedgerOffloadBucket);
        properties.setProperty("s3ManagedLedgerOffloadServiceEndpoint", s3ManagedLedgerOffloadServiceEndpoint);
        properties.setProperty("s3ManagedLedgerOffloadMaxBlockSizeInBytes",
                "" + s3ManagedLedgerOffloadMaxBlockSizeInBytes);
        properties.setProperty("s3ManagedLedgerOffloadReadBufferSizeInBytes",
                "" + s3ManagedLedgerOffloadReadBufferSizeInBytes);
        properties.setProperty("s3ManagedLedgerOffloadRole", s3ManagedLedgerOffloadRole);
        properties.setProperty("s3ManagedLedgerOffloadRoleSessionName", s3ManagedLedgerOffloadRoleSessionName);

        properties.setProperty("s3ManagedLedgerOffloadCredentialId", s3ManagedLedgerOffloadCredentialId);
        properties.setProperty("s3ManagedLedgerOffloadCredentialSecret", s3ManagedLedgerOffloadCredentialSecret);

        properties.setProperty("gcsManagedLedgerOffloadRegion", gcsManagedLedgerOffloadRegion);
        properties.setProperty("gcsManagedLedgerOffloadBucket", gcsManagedLedgerOffloadBucket);
        properties.setProperty("gcsManagedLedgerOffloadMaxBlockSizeInBytes",
                "" + gcsManagedLedgerOffloadMaxBlockSizeInBytes);
        properties.setProperty("gcsManagedLedgerOffloadReadBufferSizeInBytes",
                "" + gcsManagedLedgerOffloadReadBufferSizeInBytes);
        properties.setProperty("gcsManagedLedgerOffloadServiceAccountKeyFile",
                gcsManagedLedgerOffloadServiceAccountKeyFile);

        properties.setProperty("fileSystemProfilePath", fileSystemProfilePath);
        properties.setProperty("fileSystemURI", fileSystemURI);

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create(properties);

        Assert.assertEquals(offloadPolicies.getOffloadersDirectory(), offloadersDirectory);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDriver(), driver);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadMaxThreads(), managedLedgerOffloadMaxThreads);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadPrefetchRounds(),
                managedLedgerOffloadPrefetchRounds);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), offloadThresholdInBytes);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInSeconds(), offloadThresholdInSeconds);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), offloadDeletionLagInMillis);

        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadRegion(), s3ManagedLedgerOffloadRegion);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadBucket(), s3ManagedLedgerOffloadBucket);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadServiceEndpoint(),
                s3ManagedLedgerOffloadServiceEndpoint);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadMaxBlockSizeInBytes(),
                s3ManagedLedgerOffloadMaxBlockSizeInBytes);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadReadBufferSizeInBytes(),
                s3ManagedLedgerOffloadReadBufferSizeInBytes);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadRole(), s3ManagedLedgerOffloadRole);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadRoleSessionName(),
                s3ManagedLedgerOffloadRoleSessionName);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadCredentialId(),
                s3ManagedLedgerOffloadCredentialId);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadCredentialSecret(),
                s3ManagedLedgerOffloadCredentialSecret);

        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadRegion(), gcsManagedLedgerOffloadRegion);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadBucket(), gcsManagedLedgerOffloadBucket);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(),
                gcsManagedLedgerOffloadMaxBlockSizeInBytes);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadReadBufferSizeInBytes(),
                gcsManagedLedgerOffloadReadBufferSizeInBytes);
        Assert.assertEquals(offloadPolicies.getGcsManagedLedgerOffloadServiceAccountKeyFile(),
                gcsManagedLedgerOffloadServiceAccountKeyFile);

        Assert.assertEquals(offloadPolicies.getFileSystemProfilePath(), fileSystemProfilePath);
        Assert.assertEquals(offloadPolicies.getFileSystemURI(), fileSystemURI);
    }

    @Test
    public void compatibleWithConfigFileTest() {
        Properties properties = new Properties();
        properties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", "" + offloadThresholdInBytes);
        properties.setProperty("managedLedgerOffloadDeletionLagMs", "" + offloadDeletionLagInMillis);

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create(properties);
        Assert.assertEquals(offloadThresholdInBytes, offloadPolicies.getManagedLedgerOffloadThresholdInBytes());
        Assert.assertEquals(offloadDeletionLagInMillis, offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis());

        properties = new Properties();
        properties.setProperty("managedLedgerOffloadThresholdInBytes", "" + (offloadThresholdInBytes + 10));
        properties.setProperty("managedLedgerOffloadDeletionLagInMillis", "" + (offloadDeletionLagInMillis + 10));

        offloadPolicies = OffloadPoliciesImpl.create(properties);
        Assert.assertEquals(Long.valueOf(offloadThresholdInBytes + 10),
                offloadPolicies.getManagedLedgerOffloadThresholdInBytes());
        Assert.assertEquals(offloadDeletionLagInMillis + 10,
                offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis().longValue());

        properties = new Properties();
        properties.setProperty("managedLedgerOffloadThresholdInBytes", "" + (offloadThresholdInBytes + 20));
        properties.setProperty("managedLedgerOffloadDeletionLagInMillis", "" + (offloadDeletionLagInMillis + 20));
        properties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", "" + offloadThresholdInBytes + 30);
        properties.setProperty("managedLedgerOffloadDeletionLagMs", "" + offloadDeletionLagInMillis + 30);

        offloadPolicies = OffloadPoliciesImpl.create(properties);
        Assert.assertEquals(Long.valueOf(offloadThresholdInBytes + 20),
                offloadPolicies.getManagedLedgerOffloadThresholdInBytes());
        Assert.assertEquals(offloadDeletionLagInMillis + 20,
                offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis().longValue());
    }

    @Test
    public void oldPoliciesCompatibleTest() {
        Policies policies = new Policies();
        Assert.assertEquals(policies.offload_threshold, -1);
        Assert.assertEquals(policies.offload_threshold_in_seconds, -1);

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.oldPoliciesCompatible(null, policies);
        Assert.assertNull(offloadPolicies);

        policies.offload_deletion_lag_ms = 1000L;
        policies.offload_threshold = 0;
        policies.offload_threshold_in_seconds = 0;
        offloadPolicies = OffloadPoliciesImpl.oldPoliciesCompatible(offloadPolicies, policies);
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), Long.valueOf(1000));
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), Long.valueOf(0));
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInSeconds(), Long.valueOf(0));

        policies.offload_deletion_lag_ms = 2000L;
        policies.offload_threshold = 100;
        policies.offload_threshold_in_seconds = 100;
        offloadPolicies = OffloadPoliciesImpl.oldPoliciesCompatible(offloadPolicies, policies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), Long.valueOf(1000));
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), Long.valueOf(0));
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInSeconds(), Long.valueOf(0));
    }

    @Test
    public void mergeTest() {
        final String topicBucket = "topic-bucket";
        OffloadPoliciesImpl topicLevelPolicies = new OffloadPoliciesImpl();
        topicLevelPolicies.setS3ManagedLedgerOffloadBucket(topicBucket);

        final String nsBucket = "ns-bucket";
        final Long nsDeletionLag = 2000L;
        OffloadPoliciesImpl nsLevelPolicies = new OffloadPoliciesImpl();
        nsLevelPolicies.setManagedLedgerOffloadDeletionLagInMillis(nsDeletionLag);
        nsLevelPolicies.setS3ManagedLedgerOffloadBucket(nsBucket);

        final String brokerDriver = "aws-s3";
        final Long brokerOffloadThreshold = 0L;
        final long brokerDeletionLag = 1000L;
        final Integer brokerOffloadMaxThreads = 2;
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", brokerDriver);
        brokerProperties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", "" + brokerOffloadThreshold);
        brokerProperties.setProperty("managedLedgerOffloadDeletionLagMs", "" + brokerDeletionLag);
        brokerProperties.setProperty("managedLedgerOffloadMaxThreads", "" + brokerOffloadMaxThreads);

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(topicLevelPolicies, nsLevelPolicies, brokerProperties);
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDriver(), brokerDriver);
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadBucket(), topicBucket);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), nsDeletionLag);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), brokerOffloadThreshold);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadMaxThreads(), brokerOffloadMaxThreads);
        Assert.assertNull(offloadPolicies.getManagedLedgerOffloadPrefetchRounds());
        Assert.assertNull(offloadPolicies.getS3ManagedLedgerOffloadRegion());
    }

    @Test
    public void testBrokerConfiguredReadThreadsAreNotShadowedByStoredPolicy() {
        // broker.conf leaves managedLedgerOffloadDriver empty and sets managedLedgerOffloadReadThreads=16.
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadReadThreads", "16");

        // A namespace policy stored via `set-offload-policies`, which has no option for read threads,
        // is built with `new OffloadPoliciesImpl()` and therefore carries the field default (2).
        OffloadPoliciesImpl nsLevelPolicies = new OffloadPoliciesImpl();
        nsLevelPolicies.setManagedLedgerOffloadDriver("aws-s3");

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, brokerProperties);
        Assert.assertNotNull(offloadPolicies);
        // The broker.conf value must win over the default carried by a stored policy.
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadReadThreads(), Integer.valueOf(16));

        // A value set explicitly at the namespace level still wins over broker.conf.
        nsLevelPolicies.setManagedLedgerOffloadReadThreads(8);
        offloadPolicies = OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, brokerProperties);
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadReadThreads(), Integer.valueOf(8));

        // When no level sets it, the merged (applied) policy reports the default that the broker will use.
        nsLevelPolicies.setManagedLedgerOffloadReadThreads(null);
        offloadPolicies = OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, new Properties());
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadReadThreads(),
                Integer.valueOf(OffloadPoliciesImpl.DEFAULT_OFFLOAD_READ_THREADS));
    }

    @Test
    public void testMergeConfigurationFallsBackToBrokerPropertiesForFieldsUnsetInStoredPolicy() {
        // The namespace policies that set-offload-threshold creates.
        OffloadPoliciesImpl nsLevelPolicies = new OffloadPoliciesImpl();
        nsLevelPolicies.setManagedLedgerOffloadThresholdInBytes(100L * M);

        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("offloadersDirectory", "/opt/pulsar/offloaders");
        brokerProperties.setProperty("s3ManagedLedgerOffloadMaxBlockSizeInBytes", "" + (128 * M));
        brokerProperties.setProperty("s3ManagedLedgerOffloadReadBufferSizeInBytes", "" + (2 * M));
        brokerProperties.setProperty("gcsManagedLedgerOffloadMaxBlockSizeInBytes", "" + (256 * M));
        brokerProperties.setProperty("gcsManagedLedgerOffloadReadBufferSizeInBytes", "" + (2 * M));

        OffloadPoliciesImpl merged =
                OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, brokerProperties);

        Assert.assertNotNull(merged);
        Assert.assertEquals(merged.getManagedLedgerOffloadThresholdInBytes(), Long.valueOf(100L * M));
        Assert.assertEquals(merged.getOffloadersDirectory(), "/opt/pulsar/offloaders");
        Assert.assertEquals(merged.getS3ManagedLedgerOffloadMaxBlockSizeInBytes(), Integer.valueOf(128 * M));
        Assert.assertEquals(merged.getS3ManagedLedgerOffloadReadBufferSizeInBytes(), Integer.valueOf(2 * M));
        Assert.assertEquals(merged.getGcsManagedLedgerOffloadMaxBlockSizeInBytes(), Integer.valueOf(256 * M));
        Assert.assertEquals(merged.getGcsManagedLedgerOffloadReadBufferSizeInBytes(), Integer.valueOf(2 * M));
    }

    @Test
    public void brokerMaxThreadsAndPrefetchRoundsMergeTest() {
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadMaxThreads", "20");
        brokerProperties.setProperty("managedLedgerOffloadPrefetchRounds", "10");

        // The namespace policies that set-offload-threshold creates.
        OffloadPoliciesImpl nsLevelPolicies = new OffloadPoliciesImpl();
        nsLevelPolicies.setManagedLedgerOffloadThresholdInBytes(0L);

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, brokerProperties);

        assertThat(offloadPolicies.getManagedLedgerOffloadMaxThreads())
                .as("managedLedgerOffloadMaxThreads from the broker").isEqualTo(20);
        assertThat(offloadPolicies.getManagedLedgerOffloadPrefetchRounds())
                .as("managedLedgerOffloadPrefetchRounds from the broker").isEqualTo(10);
    }

    @Test
    public void testRoleSessionNameFromBrokerConfigNotShadowedByStoredPolicy() {
        // broker.conf sets the STS role session name
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", "aws-s3");
        brokerProperties.setProperty("s3ManagedLedgerOffloadRole", "my-role");
        brokerProperties.setProperty("s3ManagedLedgerOffloadRoleSessionName", "my-session");

        // a stored policy that never set the session name, for example the policy created by
        // `pulsar-admin namespaces set-offload-threshold`, which stores a new OffloadPoliciesImpl()
        OffloadPoliciesImpl nsLevelPolicies = new OffloadPoliciesImpl();

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, brokerProperties);

        Assert.assertNotNull(offloadPolicies);
        // the broker-level value must not be shadowed by the default stored in a fresh policy
        Assert.assertEquals(offloadPolicies.getS3ManagedLedgerOffloadRoleSessionName(), "my-session");
    }

    @Test
    public void testRoleSessionNameOfLegacyStoredPolicy() throws Exception {
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", "aws-s3");
        brokerProperties.setProperty("s3ManagedLedgerOffloadRoleSessionName", "my-session");

        // A policy stored before the default was removed carries the previous default as if it was configured.
        // It cannot be told apart from an explicit value, so it keeps taking precedence over the broker value.
        OffloadPoliciesImpl legacyPolicies = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"s3ManagedLedgerOffloadRoleSessionName\":\"pulsar-s3-offload\"}", OffloadPoliciesImpl.class);
        Assert.assertEquals(OffloadPoliciesImpl.mergeConfiguration(null, legacyPolicies, brokerProperties)
                .getS3ManagedLedgerOffloadRoleSessionName(), "pulsar-s3-offload");

        // A policy stored without the field, or re-stored after the default was removed, defers to the broker.
        OffloadPoliciesImpl policiesWithoutSessionName = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"managedLedgerOffloadThresholdInBytes\":0}", OffloadPoliciesImpl.class);
        Assert.assertEquals(
                OffloadPoliciesImpl.mergeConfiguration(null, policiesWithoutSessionName, brokerProperties)
                        .getS3ManagedLedgerOffloadRoleSessionName(), "my-session");
    }

    @Test
    public void brokerExtraConfigMergeTest() {
        final String bucketPrefix = "o-123/c-456";
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", "aws-s3");
        brokerProperties.setProperty(EXTRA_CONFIG_PREFIX + "tieredStorageBucketPrefix", bucketPrefix);

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(null, null, brokerProperties);

        Assert.assertNotNull(offloadPolicies);
        assertEquals(offloadPolicies.getManagedLedgerExtraConfigurations(),
                Map.of("tieredStorageBucketPrefix", bucketPrefix));
    }

    @Test
    public void higherLevelExtraConfigOverridesBrokerExtraConfigMergeTest() {
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", "aws-s3");
        brokerProperties.setProperty(EXTRA_CONFIG_PREFIX + "tieredStorageBucketPrefix", "broker-prefix");
        brokerProperties.setProperty(EXTRA_CONFIG_PREFIX + "brokerOnly", "broker-value");

        OffloadPoliciesImpl topicLevelPolicies = new OffloadPoliciesImpl();
        topicLevelPolicies.getManagedLedgerExtraConfigurations().put("tieredStorageBucketPrefix", "topic-prefix");
        topicLevelPolicies.getManagedLedgerExtraConfigurations().put("topicOnly", "topic-value");

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(topicLevelPolicies, null, brokerProperties);

        Assert.assertNotNull(offloadPolicies);
        assertEquals(offloadPolicies.getManagedLedgerExtraConfigurations(),
                Map.of("tieredStorageBucketPrefix", "topic-prefix",
                        "brokerOnly", "broker-value",
                        "topicOnly", "topic-value"));
    }

    @Test
    public void emptyHigherLevelExtraConfigInheritsBrokerExtraConfigMergeTest() {
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", "aws-s3");
        brokerProperties.setProperty(EXTRA_CONFIG_PREFIX + "tieredStorageBucketPrefix", "broker-prefix");

        OffloadPoliciesImpl nsLevelPolicies = new OffloadPoliciesImpl();

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(null, nsLevelPolicies, brokerProperties);

        Assert.assertNotNull(offloadPolicies);
        assertEquals(offloadPolicies.getManagedLedgerExtraConfigurations(),
                Map.of("tieredStorageBucketPrefix", "broker-prefix"));
    }

    @Test
    public void emptyHigherLevelExtraConfigOverridesBrokerExtraConfigMergeTest() {
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadDriver", "aws-s3");
        brokerProperties.setProperty(EXTRA_CONFIG_PREFIX + "tieredStorageBucketPrefix", "broker-prefix");

        OffloadPoliciesImpl topicLevelPolicies = new OffloadPoliciesImpl();
        topicLevelPolicies.getManagedLedgerExtraConfigurations().put("tieredStorageBucketPrefix", "");

        OffloadPoliciesImpl offloadPolicies =
                OffloadPoliciesImpl.mergeConfiguration(topicLevelPolicies, null, brokerProperties);

        Assert.assertNotNull(offloadPolicies);
        assertEquals(offloadPolicies.getManagedLedgerExtraConfigurations(),
                Map.of("tieredStorageBucketPrefix", ""));
    }


    @Test
    public void brokerPropertyCompatibleTest() {
        final Long brokerOffloadThreshold = 0L;
        final Long brokerDeletionLag = 2000L;
        final String brokerReadPriority = "bookkeeper-first";

        // 1. mergeConfiguration test
        Properties brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", "" + brokerOffloadThreshold);
        brokerProperties.setProperty("managedLedgerOffloadDeletionLagMs", "" + brokerDeletionLag);
        brokerProperties.setProperty("managedLedgerDataReadPriority", "" + brokerReadPriority);
        OffloadPoliciesImpl offloadPolicies =
          OffloadPoliciesImpl.mergeConfiguration(null, null, brokerProperties);
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), brokerOffloadThreshold);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), brokerDeletionLag);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadedReadPriority().toString(), brokerReadPriority);

        // 2. compatibleWithBrokerConfigFile test
        brokerProperties = new Properties();
        brokerProperties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", "" + brokerOffloadThreshold);
        brokerProperties.setProperty("managedLedgerOffloadDeletionLagMs", "" + brokerDeletionLag);
        brokerProperties.setProperty("managedLedgerDataReadPriority", "" + brokerReadPriority);
        offloadPolicies = OffloadPoliciesImpl.create(brokerProperties);
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), brokerOffloadThreshold);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), brokerDeletionLag);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadedReadPriority().toString(), brokerReadPriority);


        brokerProperties = new Properties();
        // 2.1 offload properties name in OffloadPoliciesImpl
        brokerProperties.setProperty("managedLedgerOffloadThresholdInBytes", "" + (brokerOffloadThreshold));
        brokerProperties.setProperty("managedLedgerOffloadDeletionLagInMillis", "" + (brokerDeletionLag));
        brokerProperties.setProperty("managedLedgerOffloadedReadPriority", "" + (brokerReadPriority));
        // 2.2 offload properties name in conf file
        brokerProperties.setProperty("managedLedgerOffloadAutoTriggerSizeThresholdBytes", ""
                + brokerOffloadThreshold + 30);
        brokerProperties.setProperty("managedLedgerOffloadDeletionLagMs", "" + brokerDeletionLag + 30);
        brokerProperties.setProperty("managedLedgerDataReadPriority", "" + "tiered-storage-first");
        offloadPolicies = OffloadPoliciesImpl.create(brokerProperties);
        Assert.assertNotNull(offloadPolicies);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadThresholdInBytes(), brokerOffloadThreshold);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(), brokerDeletionLag);
        Assert.assertEquals(offloadPolicies.getManagedLedgerOffloadedReadPriority().toString(), brokerReadPriority);
    }

    @Test
    public void testSupportExtraOffloadDrivers() throws Exception {
        System.setProperty("pulsar.extra.offload.drivers", "driverA, driverB");
        // using the custom classloader to reload the offload policies class to read the
        // system property correctly.
        TestClassLoader loader = new TestClassLoader();
        Class<?> clazz = loader.loadClass("org.apache.pulsar.common.policies.data.OffloadPoliciesImpl");
        Object o = clazz.getDeclaredConstructor().newInstance();
        clazz.getDeclaredMethod("setManagedLedgerOffloadDriver", String.class).invoke(o, "driverA");
        Method method = clazz.getDeclaredMethod("driverSupported");
        Assert.assertEquals(method.invoke(o), true);
        clazz.getDeclaredMethod("setManagedLedgerOffloadDriver", String.class).invoke(o, "driverB");
        Assert.assertEquals(method.invoke(o), true);
        clazz.getDeclaredMethod("setManagedLedgerOffloadDriver", String.class).invoke(o, "driverC");
        Assert.assertEquals(method.invoke(o), false);
        clazz.getDeclaredMethod("setManagedLedgerOffloadDriver", String.class).invoke(o, "aws-s3");
        Assert.assertEquals(method.invoke(o), true);
    }

    /**
     * Convert a {@code file:} URL to a filesystem path.
     * Use {@code Paths.get(url.toURI())} rather than {@code URL.getPath()}, which is not a filesystem path.
     */
    static Path pathFromFileUrl(URL url) throws URISyntaxException {
        return Paths.get(url.toURI());
    }

    @Test
    public void testPathFromFileUrlDecodesPercentEncodedCharacters() throws Exception {
        // Issue 21868: on Windows, URL.getPath() of a file URL looks like "/C:/...", and Paths.get
        // throws InvalidPathException (illegal ':' at index 2). That exception cannot be reproduced
        // on Linux, where ':' is a legal path character. This test covers the same class of bug
        // that is reproducible here: URL.getPath() keeps percent-encoding, so a directory whose
        // name contains a space is not found.
        Path dir = Files.createTempDirectory("offload policies");
        try {
            URL url = dir.toUri().toURL();
            Path resolved = pathFromFileUrl(url).toAbsolutePath().normalize();
            assertThat(resolved)
                    .as("file URL with a percent-encoded space must resolve to the real directory")
                    .isEqualTo(dir.toAbsolutePath().normalize());
            assertThat(resolved.toString())
                    .as("resolved path must not retain a percent-encoded space from URL.getPath()")
                    .doesNotContain("%20");
        } finally {
            Files.deleteIfExists(dir);
        }
    }

    // this is used for the testSupportExtraOffloadDrivers. Because we need to change the system property,
    // we need to reload the class to read the system property.
    static class TestClassLoader extends ClassLoader {
        @Override
        public Class<?> loadClass(String name) throws ClassNotFoundException {
            if (name.contains("OffloadPoliciesImpl")) {
                return getClass(name);
            }
            return super.loadClass(name);
        }

        private Class<?> getClass(String name) {
            String classFile = name.replace('.', File.separatorChar) + ".class";
            try {
                URL testClassesUrl = getClass().getClassLoader().getResource(".");
                Path testClassesDir = pathFromFileUrl(testClassesUrl);
                Path mainClassesDir;
                if (testClassesDir.endsWith(Paths.get("classes", "java", "test"))) {
                    // Gradle layout: build/classes/java/test -> build/classes/java/main
                    mainClassesDir = testClassesDir.getParent().resolve("main");
                } else {
                    // Maven layout: target/test-classes -> target/classes
                    mainClassesDir = testClassesDir.getParent().resolve("classes");
                }
                String file = mainClassesDir.resolve(classFile).toString();
                byte[] byteArr = loadClassData(file);
                Class<?> c = defineClass(name, byteArr, 0, byteArr.length);
                resolveClass(c);
                return c;
            } catch (Exception e) {
                e.printStackTrace();
                return null;
            }
        }

        private byte[] loadClassData(String name) throws IOException {
            InputStream stream = Files.newInputStream(Paths.get(name));
            int size = stream.available();
            byte buff[] = new byte[size];
            DataInputStream in = new DataInputStream(stream);
            // Reading the binary data
            in.readFully(buff);
            in.close();
            return buff;
        }
    }

    @Test
    public void testCreateOffloadPoliciesWithExtraConfiguration() {
        Properties properties = new Properties();
        properties.put(EXTRA_CONFIG_PREFIX + "Key1", "value1");
        properties.put(EXTRA_CONFIG_PREFIX + "Key2", "value2");
        OffloadPoliciesImpl policies = OffloadPoliciesImpl.create(properties);

        Map<String, String> extraConfigurations = policies.getManagedLedgerExtraConfigurations();
        Assert.assertEquals(extraConfigurations.size(), 2);
        Assert.assertEquals(extraConfigurations.get("Key1"), "value1");
        Assert.assertEquals(extraConfigurations.get("Key2"), "value2");
    }

    /**
     * Test toProperties as well as create from properties.
     * @throws Exception
     */
    @Test
    public void testToProperties() throws Exception {
        // Base information convert.
        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create("aws-s3", "test-region", "test-bucket",
                "http://test.endpoint", null, null, null, null, 32 * 1024 * 1024, 5 * 1024 * 1024,
                10 * 1024 * 1024L, 100L, 10000L, OffloadedReadPriority.TIERED_STORAGE_FIRST);
        assertEquals(offloadPolicies, OffloadPoliciesImpl.create(offloadPolicies.toProperties()));

        // Set useless config to offload policies. Make sure convert conversion result is the same.
        offloadPolicies.setFileSystemProfilePath("/test/file");
        assertEquals(offloadPolicies, OffloadPoliciesImpl.create(offloadPolicies.toProperties()));

        // Set extra config to offload policies. Make sure convert conversion result is the same.
        Map<String, String> extraConfiguration = new HashMap<>();
        extraConfiguration.put("key1", "value1");
        extraConfiguration.put("key2", "value2");
        offloadPolicies.setManagedLedgerExtraConfigurations(extraConfiguration);
        assertEquals(offloadPolicies, OffloadPoliciesImpl.create(offloadPolicies.toProperties()));
    }

    @Test
    public void testDefaultOffloadPolicies() {
        OffloadPoliciesImpl offloadPolicies = new OffloadPoliciesImpl();
        assertNull(offloadPolicies.getManagedLedgerOffloadedReadPriority());
        assertNull(offloadPolicies.getManagedLedgerOffloadDeletionLagInMillis());
        assertNull(offloadPolicies.getManagedLedgerOffloadThresholdInSeconds());
        assertNull(offloadPolicies.getManagedLedgerOffloadThresholdInBytes());
        assertNull(offloadPolicies.getManagedLedgerOffloadMaxThreads());
        assertNull(offloadPolicies.getManagedLedgerOffloadPrefetchRounds());
    }
}

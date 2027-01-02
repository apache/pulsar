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
package org.apache.pulsar.broker.admin;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;
import org.testng.asserts.SoftAssert;

@Test(groups = "broker-admin")
public class ScalableTopicsAuthZTest extends AuthZTest {

    private static final String NAMESPACE = "public/default";

    @SneakyThrows
    @BeforeClass(alwaysRun = true)
    public void setup() {
        configureTokenAuthentication();
        configureDefaultAuthorization();
        start();
        this.superUserAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        final TenantInfo tenantInfo = superUserAdmin.tenants().getTenantInfo("public");
        tenantInfo.getAdminRoles().add(TENANT_ADMIN_SUBJECT);
        superUserAdmin.tenants().updateTenant("public", tenantInfo);
        this.tenantManagerAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
    }

    @SneakyThrows
    @AfterClass(alwaysRun = true)
    public void cleanup() {
        close();
    }

    private PulsarAdmin nobodyAdmin() throws Exception {
        return PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(NOBODY_TOKEN))
                .build();
    }

    private static String randomTopic() {
        return NAMESPACE + "/" + UUID.randomUUID();
    }

    /** A segment URL is segment://tenant/namespace/topic/descriptor. */
    private static String segmentTopicOf(String topic) {
        return "segment://" + topic + "/0000-7fff-1";
    }

    /** Asserts that calling {@code call} throws {@link PulsarAdminException.NotAuthorizedException}. */
    private static void assertNotAuthorized(ThrowingRunnable call) {
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class, call::run);
    }

    /**
     * Asserts that {@code call} either succeeds or fails with anything other than NotAuthorized.
     * Used to verify that the role is allowed past the authz check, without depending on the
     * scalable-topic happy path being fully wired up in the test harness.
     */
    private static void assertAuthorized(ThrowingRunnable call) {
        try {
            call.run();
        } catch (PulsarAdminException.NotAuthorizedException e) {
            Assert.fail("Operation should have been authorized, got NotAuthorized instead", e);
        } catch (Throwable ignored) {
            // Any other failure is fine — we only care about the authz contract.
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Throwable;
    }

    // -------- ScalableTopics: tenant-admin-allowed endpoints --------

    @Test
    public void testListScalableTopicsAuthZ() throws Exception {
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().listScalableTopics(NAMESPACE));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().listScalableTopics(NAMESPACE));
        assertAuthorized(() -> superUserAdmin.scalableTopics().listScalableTopics(NAMESPACE));
    }

    @Test
    public void testCreateScalableTopicAuthZ() throws Exception {
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().createScalableTopic(randomTopic(), 1));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().createScalableTopic(randomTopic(), 1));
        assertAuthorized(() -> superUserAdmin.scalableTopics().createScalableTopic(randomTopic(), 1));
    }

    @Test
    public void testGetScalableTopicMetadataAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().getMetadata(topic));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().getMetadata(topic));
        assertAuthorized(() -> superUserAdmin.scalableTopics().getMetadata(topic));
    }

    @Test
    public void testDeleteScalableTopicAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().deleteScalableTopic(topic, true));
        // tenant admin allowed; we let it succeed (or get NotFound on a second attempt).
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().deleteScalableTopic(topic, true));
        assertAuthorized(() -> superUserAdmin.scalableTopics().deleteScalableTopic(randomTopic(), true));
    }

    @Test
    public void testGetStatsAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().getStats(topic));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().getStats(topic));
        assertAuthorized(() -> superUserAdmin.scalableTopics().getStats(topic));
    }

    @Test
    public void testGetSegmentStatsAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().getSegmentStats(topic, 0L));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().getSegmentStats(topic, 0L));
        assertAuthorized(() -> superUserAdmin.scalableTopics().getSegmentStats(topic, 0L));
    }

    @Test
    public void testCreateSubscriptionAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics()
                .createSubscription(topic, "sub-nobody", ScalableSubscriptionType.STREAM));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics()
                .createSubscription(topic, "sub-tenant", ScalableSubscriptionType.STREAM));
        assertAuthorized(() -> superUserAdmin.scalableTopics()
                .createSubscription(topic, "sub-super", ScalableSubscriptionType.STREAM));
    }

    @Test
    public void testDeleteSubscriptionAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().deleteSubscription(topic, "sub-x"));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().deleteSubscription(topic, "sub-x"));
        assertAuthorized(() -> superUserAdmin.scalableTopics().deleteSubscription(topic, "sub-x"));
    }

    // -------- ScalableTopics: segment layout changes, tenant-admin-allowed like partition count changes --------

    @Test
    public void testSplitSegmentAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().splitSegment(topic, 1L));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().splitSegment(topic, 1L));
        assertAuthorized(() -> superUserAdmin.scalableTopics().splitSegment(topic, 1L));
    }

    @Test
    public void testMergeSegmentsAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().mergeSegments(topic, 1L, 2L));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().mergeSegments(topic, 1L, 2L));
        assertAuthorized(() -> superUserAdmin.scalableTopics().mergeSegments(topic, 1L, 2L));
    }

    @Test
    public void testRebucketSegmentAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().rebucketSegment(topic, 1L, 2));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().rebucketSegment(topic, 1L, 2));
        assertAuthorized(() -> superUserAdmin.scalableTopics().rebucketSegment(topic, 1L, 2));
    }

    // -------- ScalableTopics: permissions, managed by tenant admins --------

    @Test
    public void testGetPermissionsAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().getPermissions(topic));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().getPermissions(topic));
        assertAuthorized(() -> superUserAdmin.scalableTopics().getPermissions(topic));
    }

    @Test
    public void testGrantPermissionAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().grantPermission(topic, "role", Set.of(AuthAction.consume)));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics()
                .grantPermission(topic, "role", Set.of(AuthAction.consume)));
        assertAuthorized(() -> superUserAdmin.scalableTopics()
                .grantPermission(topic, "role", Set.of(AuthAction.consume)));
    }

    @Test
    public void testRevokePermissionAuthZ() throws Exception {
        final String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().revokePermissions(topic, "role"));
        assertAuthorized(() -> tenantManagerAdmin.scalableTopics().revokePermissions(topic, "role"));
        assertAuthorized(() -> superUserAdmin.scalableTopics().revokePermissions(topic, "role"));
    }

    // -------- Segments resource: super-user only on all endpoints --------

    @Test
    public void testCreateSegmentAuthZ() throws Exception {
        final String segment = segmentTopicOf(randomTopic());
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().createSegment(segment, List.of()));
        assertNotAuthorized(() -> tenantManagerAdmin.scalableTopics().createSegment(segment, List.of()));
        assertAuthorized(() -> superUserAdmin.scalableTopics().createSegment(segment, List.of()));
    }

    @Test
    public void testTerminateSegmentAuthZ() throws Exception {
        final String segment = segmentTopicOf(randomTopic());
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().terminateSegment(segment));
        assertNotAuthorized(() -> tenantManagerAdmin.scalableTopics().terminateSegment(segment));
        assertAuthorized(() -> superUserAdmin.scalableTopics().terminateSegment(segment));
    }

    @Test
    public void testDeleteSegmentAuthZ() throws Exception {
        final String segment = segmentTopicOf(randomTopic());
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().deleteSegment(segment, true));
        assertNotAuthorized(() -> tenantManagerAdmin.scalableTopics().deleteSegment(segment, true));
        assertAuthorized(() -> superUserAdmin.scalableTopics().deleteSegment(segment, true));
    }

    @Test
    public void testOffloadAuthZ() throws Exception {
        String topic = randomTopic();
        superUserAdmin.scalableTopics().createScalableTopic(topic, 1);
        @Cleanup PulsarAdmin nobody = nobodyAdmin();
        assertNotAuthorized(() -> nobody.scalableTopics().triggerOffload(topic));
        assertNotAuthorized(() -> nobody.scalableTopics().offloadStatus(topic));
        assertNotAuthorized(() -> nobody.scalableTopics().triggerSegmentOffload(topic, 0));
        assertNotAuthorized(() -> nobody.scalableTopics().segmentOffloadStatus(topic, 0));
        var topics = tenantManagerAdmin.scalableTopics();
        topics.triggerOffload(topic);
        Assert.assertEquals(topics.offloadStatus(topic).keySet(), Set.of(0L));
        topics.triggerSegmentOffload(topic, 0);
        Assert.assertNotNull(topics.segmentOffloadStatus(topic, 0));
    }

    @Test
    public void testReadOnlyPolicies() throws Exception {
        String regular = randomTopic();
        String topic = randomTopic();
        String partitioned = randomTopic();
        String scalable = randomTopic();
        String segment = segmentTopicOf(randomTopic());
        var topics = superUserAdmin.topics();
        var scalableTopics = superUserAdmin.scalableTopics();
        topics.createNonPartitionedTopic(regular);
        topics.createNonPartitionedTopic(topic);
        topics.grantPermission(topic, "reader", Set.of(AuthAction.consume));
        topics.createPartitionedTopic(partitioned, 2);
        scalableTopics.createScalableTopic(scalable, 1);
        scalableTopics.createSegment(segment, List.of());

        var store = getPulsarService().getConfigurationMetadataStore();
        String path = NamespaceResources.POLICIES_READONLY_FLAG_PATH;
        store.put(path, new byte[0], Optional.empty()).join();
        try {
            SoftAssert checks = new SoftAssert();
            checks.assertEquals(Assert.expectThrows(PulsarAdminException.class,
                    () -> topics.delete(regular)).getStatusCode(), 403, "delete");
            checks.assertEquals(Assert.expectThrows(PulsarAdminException.class,
                    () -> topics.deletePartitionedTopic(partitioned)).getStatusCode(), 403, "delete partitions");
            checks.assertEquals(Assert.expectThrows(PulsarAdminException.class,
                    () -> scalableTopics.deleteSegment(segment, true)).getStatusCode(), 403, "delete segment");
            checks.assertEquals(Assert.expectThrows(PulsarAdminException.class,
                    () -> scalableTopics.deleteScalableTopic(scalable, false)).getStatusCode(), 403, "delete scalable");
            checks.assertEquals(Assert.expectThrows(PulsarAdminException.class,
                    () -> scalableTopics.migrateToScalable(topic, true)).getStatusCode(), 403, "migrate");
            checks.assertAll();
        } finally {
            store.delete(path, Optional.empty()).join();
        }
        Assert.assertTrue(topics.getList(NAMESPACE).contains("persistent://" + regular));
        Assert.assertEquals(topics.getPartitionedTopicMetadata(partitioned).partitions, 2);
        Assert.assertTrue(getPulsarService().getBrokerService().getTopicIfExists(segment).join().isPresent());
        Assert.assertNotNull(scalableTopics.getMetadata(scalable));
        Assert.assertEquals(topics.getPermissions(topic).get("reader"), Set.of(AuthAction.consume));
    }
}

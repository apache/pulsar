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

import static org.apache.pulsar.common.policies.data.PoliciesUtil.getBundles;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.servlet.ServletContext;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.UriInfo;
import org.apache.pulsar.broker.admin.v2.Namespaces;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.BookieAffinityGroupData;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class NamespacesV2Test extends MockedPulsarServiceBaseTest {
    private static final Logger log = LoggerFactory.getLogger(NamespacesV2Test.class);

    private Namespaces namespaces;

    private List<NamespaceName> testLocalNamespaces;
    private final String testNamespace = "v2-test-namespace";
    private final String testTenant = "v2-tenant";
    private final String testLocalCluster = "use";

    protected NamespaceService nsSvc;
    protected Field uriField;
    protected UriInfo uriInfo;

    public NamespacesV2Test() {
        super();
    }

    @BeforeClass
    public void initNamespace() throws Exception {
        testLocalNamespaces = new ArrayList<>();
        testLocalNamespaces.add(NamespaceName.get(this.testTenant, this.testLocalCluster, this.testNamespace));

        uriField = PulsarWebResource.class.getDeclaredField("uri");
        uriField.setAccessible(true);
        uriInfo = mock(UriInfo.class);
    }

    @Override
    @BeforeMethod
    public void setup() throws Exception {
        conf.setClusterName(testLocalCluster);
        super.internalSetup();

        namespaces = spy(Namespaces.class);
        namespaces.setServletContext(mock(ServletContext.class));
        namespaces.setPulsar(pulsar);
        doReturn(false).when(namespaces).isRequestHttps();
        doReturn("test").when(namespaces).clientAppId();
        doReturn(null).when(namespaces).originalPrincipal();
        doReturn(null).when(namespaces).clientAuthData();
        doReturn(Set.of("use", "usw", "usc", "global")).when(namespaces).clusters();

        admin.clusters().createCluster("use", ClusterData.builder().serviceUrl("http://broker-use.com:8080").build());
        admin.clusters().createCluster("usw", ClusterData.builder().serviceUrl("http://broker-usw.com:8080").build());
        admin.clusters().createCluster("usc", ClusterData.builder().serviceUrl("http://broker-usc.com:8080").build());
        admin.tenants().createTenant(this.testTenant,
                new TenantInfoImpl(Set.of("role1", "role2"), Set.of("use", "usc", "usw")));

        createTestNamespaces(this.testLocalNamespaces);

        doThrow(new RestException(Response.Status.UNAUTHORIZED, "unauthorized")).when(namespaces)
                .validateNamespacePolicyOperation(NamespaceName.get("other-tenant/use/test-namespace-1"),
                        PolicyName.PERSISTENCE, PolicyOperation.WRITE);

        doThrow(new RestException(Response.Status.UNAUTHORIZED, "unauthorized")).when(namespaces)
                .validateNamespacePolicyOperation(NamespaceName.get("other-tenant/use/test-namespace-1"),
                        PolicyName.RETENTION, PolicyOperation.WRITE);

        nsSvc = pulsar.getNamespaceService();
    }

    @Override
    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        super.internalCleanup();
        conf.setClusterName(testLocalCluster);
    }

    private void createTestNamespaces(List<NamespaceName> nsnames) throws Exception {
        for (NamespaceName nsName : nsnames) {
            asyncRequests(ctx -> namespaces.createNamespace(ctx, nsName.getTenant(),
                    nsName.getLocalName(), null));
        }
    }

    @Test
    public void testOperationSubscribeRate() throws Exception {
        // 1. set subscribe rate
        asyncRequests(response -> namespaces.setSubscribeRate(response, this.testTenant,
                this.testNamespace, new SubscribeRate()));

        // 2. query subscribe rate & check
        SubscribeRate subscribeRate =
                (SubscribeRate) asyncRequests(response -> namespaces.getSubscribeRate(response,
                        this.testTenant, this.testNamespace));
        assertTrue(Objects.nonNull(subscribeRate));
        assertTrue(Objects.isNull(SubscribeRate.normalize(subscribeRate)));

        // 3. remove & check
        asyncRequests(response -> namespaces.deleteSubscribeRate(response, this.testTenant, this.testNamespace));
        subscribeRate =
                (SubscribeRate) asyncRequests(response -> namespaces.getSubscribeRate(response,
                        this.testTenant, this.testNamespace));
        assertTrue(Objects.isNull(subscribeRate));

        // 4. invalid namespace check
        String invalidNamespace = this.testNamespace + "/";
        try {
            asyncRequests(response -> namespaces.setSubscribeRate(response, this.testTenant, invalidNamespace,
                    new SubscribeRate()));
            fail("should have failed");
        } catch (RestException e) {
            assertEquals(e.getResponse().getStatus(), Response.Status.PRECONDITION_FAILED.getStatusCode());
        }
    }

    @Test
    public void testOperationPublishRate() throws Exception {
        // 1. set publish rate
        asyncRequests(response -> namespaces.setPublishRate(response, this.testTenant, this.testNamespace,
                new PublishRate()));

        // 2. get publish rate and check
        PublishRate publishRate = (PublishRate) asyncRequests(response -> namespaces.getPublishRate(response,
                this.testTenant, this.testNamespace));
        assertTrue(Objects.nonNull(publishRate));

        // 3. remove publish rate and check
        asyncRequests(responses -> namespaces.removePublishRate(responses, this.testTenant, this.testNamespace));
        publishRate = (PublishRate) asyncRequests(response -> namespaces.getPublishRate(response,
                this.testTenant, this.testNamespace));
        assertTrue(Objects.isNull(publishRate));
    }

    @Test
    public void testOperationDispatchRate() throws Exception {
        // 1. set dispatch rate
        asyncRequests(response -> namespaces.setDispatchRate(response, this.testTenant, this.testNamespace,
                new DispatchRateImpl()));

        // 2. get dispatch rate and check
        DispatchRate dispatchRate = (DispatchRateImpl) asyncRequests(response -> namespaces.getDispatchRate(response,
                this.testTenant, this.testNamespace));
        assertTrue(Objects.nonNull(dispatchRate));

        // 3. remove dispatch rate and check
        asyncRequests(responses -> namespaces.deleteDispatchRate(responses, this.testTenant, this.testNamespace));
        dispatchRate = (DispatchRateImpl) asyncRequests(response -> namespaces.getDispatchRate(response,
                this.testTenant, this.testNamespace));
        assertTrue(Objects.isNull(dispatchRate));
    }

    @Test
    public void testOperationDelayedDelivery() throws Exception {
        boolean isActive = true;
        long tickTime = 1000;
        long maxDeliveryDelayInMillis = 5000;
        // 1. set delayed delivery policy
        namespaces.setDelayedDeliveryPolicies(this.testTenant, this.testNamespace,
                DelayedDeliveryPolicies.builder()
                        .active(isActive)
                        .tickTime(tickTime)
                        .maxDeliveryDelayInMillis(maxDeliveryDelayInMillis)
                        .build());

        // 2. query delayed delivery policy & check
        DelayedDeliveryPolicies policy =
                (DelayedDeliveryPolicies) asyncRequests(response -> namespaces.getDelayedDeliveryPolicies(response,
                        this.testTenant, this.testNamespace));
        assertEquals(policy.isActive(), isActive);
        assertEquals(policy.getTickTime(), tickTime);
        assertEquals(policy.getMaxDeliveryDelayInMillis(), maxDeliveryDelayInMillis);

        // 3. remove & check
        namespaces.removeDelayedDeliveryPolicies(this.testTenant, this.testNamespace);
        policy =
                (DelayedDeliveryPolicies) asyncRequests(response -> namespaces.getDelayedDeliveryPolicies(response,
                        this.testTenant, this.testNamespace));
        assertTrue(Objects.isNull(policy));

        // 4. invalid namespace check
        String invalidNamespace = this.testNamespace + "/";
        try {
            namespaces.setDelayedDeliveryPolicies(this.testTenant, invalidNamespace,
                    DelayedDeliveryPolicies.builder().build());
            fail("should have failed");
        } catch (RestException e) {
            assertEquals(e.getResponse().getStatus(), Response.Status.PRECONDITION_FAILED.getStatusCode());
        }
    }

    @Test
    public void testSetBookieAffinityGroupWithEmptyPolicies() throws Exception {
        // 1. create namespace with empty policies
        String setBookieAffinityGroupNs = "test-set-bookie-affinity-group-ns";
        asyncRequests(response -> namespaces.createNamespace(response, testTenant, setBookieAffinityGroupNs, null));

        // 2.set bookie affinity group
        String primaryAffinityGroup = "primary-affinity-group";
        String secondaryAffinityGroup = "secondary-affinity-group";
        BookieAffinityGroupData bookieAffinityGroupDataReq =
                BookieAffinityGroupData.builder().bookkeeperAffinityGroupPrimary(primaryAffinityGroup)
                        .bookkeeperAffinityGroupSecondary(secondaryAffinityGroup).build();
        asyncRequests(response -> namespaces.setBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs,
                bookieAffinityGroupDataReq));

        // 3.query namespace num bundles, should be conf.getDefaultNumberOfNamespaceBundles()
        BundlesData bundlesData = (BundlesData) asyncRequests(
                response -> namespaces.getBundlesData(response, testTenant, setBookieAffinityGroupNs));
        assertEquals(bundlesData.getNumBundles(), conf.getDefaultNumberOfNamespaceBundles());

        // 4.assert namespace bookie affinity group
        BookieAffinityGroupData bookieAffinityGroupDataResp = (BookieAffinityGroupData) asyncRequests(
                response -> namespaces.getBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs));
        assertEquals(bookieAffinityGroupDataResp, bookieAffinityGroupDataReq);
    }

    @Test
    public void testSetBookieAffinityGroupWithExistBundlePolicies() throws Exception {
        // 1. create namespace with specified num bundles
        String setBookieAffinityGroupNs = "test-set-bookie-affinity-group-ns";
        Policies policies = new Policies();
        policies.bundles = getBundles(10);
        asyncRequests(response -> namespaces.createNamespace(response, testTenant, setBookieAffinityGroupNs, policies));

        // 2.set bookie affinity group
        String primaryAffinityGroup = "primary-affinity-group";
        String secondaryAffinityGroup = "secondary-affinity-group";
        BookieAffinityGroupData bookieAffinityGroupDataReq =
                BookieAffinityGroupData.builder().bookkeeperAffinityGroupPrimary(primaryAffinityGroup)
                        .bookkeeperAffinityGroupSecondary(secondaryAffinityGroup).build();
        asyncRequests(response -> namespaces.setBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs,
                bookieAffinityGroupDataReq));

        // 3.query namespace num bundles, should be policies.bundles, which we set before
        BundlesData bundlesData = (BundlesData) asyncRequests(
                response -> namespaces.getBundlesData(response, testTenant, setBookieAffinityGroupNs));
        assertEquals(bundlesData, policies.bundles);

        // 4.assert namespace bookie affinity group
        BookieAffinityGroupData bookieAffinityGroupDataResp = (BookieAffinityGroupData) asyncRequests(
                response -> namespaces.getBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs));
        assertEquals(bookieAffinityGroupDataResp, bookieAffinityGroupDataReq);
    }

    @Test
    public void testLocalPolicyWritesForMissingNamespace() throws Exception {
        for (String ns : List.of(testTenant + "/missing", testTenant + "-missing/" + testNamespace)) {
            assertThatThrownBy(() -> admin.namespaces().setNamespaceAntiAffinityGroup(ns, "group"))
                    .isInstanceOf(NotFoundException.class);
            assertThatThrownBy(() -> admin.namespaces().updateMigrationState(ns, true))
                    .isInstanceOf(NotFoundException.class);
            assertThat(getPulsar().getPulsarResources().getLocalPolicies().getLocalPolicies(NamespaceName.get(ns)))
                    .isEmpty();
        }
    }

    @Test
    public void testSetNamespaceAntiAffinityGroupWithEmptyPolicies() throws Exception {
        // 1. create namespace with empty policies
        String setNamespaceAntiAffinityGroupNs = "test-set-namespace-anti-affinity-group-ns";
        asyncRequests(
                response -> namespaces.createNamespace(response, testTenant, setNamespaceAntiAffinityGroupNs, null));

        // 2.set namespace anti affinity group
        String namespaceAntiAffinityGroupReq = "namespace-anti-affinity-group";
        asyncRequests(response -> namespaces.setNamespaceAntiAffinityGroup(response, testTenant,
                setNamespaceAntiAffinityGroupNs, namespaceAntiAffinityGroupReq));

        // 3.query namespace num bundles, should be conf.getDefaultNumberOfNamespaceBundles()
        BundlesData bundlesData = (BundlesData) asyncRequests(
                response -> namespaces.getBundlesData(response, testTenant, setNamespaceAntiAffinityGroupNs));
        assertEquals(bundlesData.getNumBundles(), conf.getDefaultNumberOfNamespaceBundles());

        // 4.assert namespace anti affinity group
        String namespaceAntiAffinityGroupResp = (String) asyncRequests(
                response -> namespaces.getNamespaceAntiAffinityGroup(response, testTenant,
                        setNamespaceAntiAffinityGroupNs));
        assertEquals(namespaceAntiAffinityGroupResp, namespaceAntiAffinityGroupReq);
    }

    @Test
    public void testSetNamespaceAntiAffinityGroupWithExistBundlePolicies() throws Exception {
        // 1. create namespace with specified num bundles
        String setNamespaceAntiAffinityGroupNs = "test-set-namespace-anti-affinity-group-ns";
        Policies policies = new Policies();
        policies.bundles = getBundles(10);
        asyncRequests(response -> namespaces.createNamespace(response, testTenant, setNamespaceAntiAffinityGroupNs,
                policies));

        // 2.set namespace anti affinity group
        String namespaceAntiAffinityGroupReq = "namespace-anti-affinity-group";
        asyncRequests(response -> namespaces.setNamespaceAntiAffinityGroup(response, testTenant,
                setNamespaceAntiAffinityGroupNs, namespaceAntiAffinityGroupReq));

        // 3.query namespace num bundles, should be policies.bundles, which we set before
        BundlesData bundlesData = (BundlesData) asyncRequests(
                response -> namespaces.getBundlesData(response, testTenant, setNamespaceAntiAffinityGroupNs));
        assertEquals(bundlesData, policies.bundles);

        // 4.assert namespace anti affinity group
        String namespaceAntiAffinityGroupResp = (String) asyncRequests(
                response -> namespaces.getNamespaceAntiAffinityGroup(response, testTenant,
                        setNamespaceAntiAffinityGroupNs));
        assertEquals(namespaceAntiAffinityGroupResp, namespaceAntiAffinityGroupReq);
    }

    @Test
    public void testEnableMigrationWithEmptyPolicies() throws Exception {
        // 1. create namespace with empty policies
        String enableMigrationGroupNs = "test-set-namespace-enable-migration-ns";
        asyncRequests(response -> namespaces.createNamespace(response, testTenant, enableMigrationGroupNs, null));

        // 2.set enable migration
        boolean enableMigrationReq = true;
        asyncRequests(response -> namespaces.enableMigration(response, testTenant, enableMigrationGroupNs,
                enableMigrationReq));

        // 3.query namespace num bundles, should be conf.getDefaultNumberOfNamespaceBundles()
        BundlesData bundlesData = (BundlesData) asyncRequests(
                response -> namespaces.getBundlesData(response, testTenant, enableMigrationGroupNs));
        assertEquals(bundlesData.getNumBundles(), conf.getDefaultNumberOfNamespaceBundles());

        // 4.assert namespace enable migration
        Policies policiesResp = (Policies) asyncRequests(
                response -> namespaces.getPolicies(response, testTenant, enableMigrationGroupNs));
        assertEquals(policiesResp.migrated, enableMigrationReq);
    }

    @Test
    public void testEnableMigrationWithExistBundlePolicies() throws Exception {
        // 1. create namespace with specified num bundles
        String enableMigrationGroupNs = "test-set-namespace-enable-migration-ns";
        Policies policiesReq = new Policies();
        policiesReq.bundles = getBundles(10);
        asyncRequests(
                response -> namespaces.createNamespace(response, testTenant, enableMigrationGroupNs, policiesReq));

        // 2.set enable migration
        boolean enableMigrationReq = true;
        asyncRequests(response -> namespaces.enableMigration(response, testTenant, enableMigrationGroupNs,
                enableMigrationReq));

        // 3.query namespace num bundles, should be policies.bundles, which we set before
        BundlesData bundlesData = (BundlesData) asyncRequests(
                response -> namespaces.getBundlesData(response, testTenant, enableMigrationGroupNs));
        assertEquals(bundlesData, policiesReq.bundles);

        // 4.assert namespace enable migration
        Policies policiesResp = (Policies) asyncRequests(
                response -> namespaces.getPolicies(response, testTenant, enableMigrationGroupNs));
        assertEquals(policiesResp.migrated, enableMigrationReq);
    }

    @Test
    public void testSetAndDeleteBookieAffinityGroup() throws Exception {
        // 1. create namespace with empty policies
        String setBookieAffinityGroupNs = "test-set-bookie-affinity-group-ns";
        asyncRequests(response -> namespaces.createNamespace(response, testTenant, setBookieAffinityGroupNs, null));

        // 2.set bookie affinity group
        String primaryAffinityGroup = "primary-affinity-group";
        String secondaryAffinityGroup = "secondary-affinity-group";
        BookieAffinityGroupData bookieAffinityGroupDataReq =
                BookieAffinityGroupData.builder().bookkeeperAffinityGroupPrimary(primaryAffinityGroup)
                        .bookkeeperAffinityGroupSecondary(secondaryAffinityGroup).build();
        asyncRequests(response -> namespaces.setBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs,
                bookieAffinityGroupDataReq));

        // 3.assert namespace bookie affinity group
        BookieAffinityGroupData bookieAffinityGroupDataResp = (BookieAffinityGroupData) asyncRequests(
                response -> namespaces.getBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs));
        assertEquals(bookieAffinityGroupDataResp, bookieAffinityGroupDataReq);

        // 4.delete bookie affinity group
        asyncRequests(response -> namespaces.deleteBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs));

        // 5.assert namespace bookie affinity group
        bookieAffinityGroupDataResp = (BookieAffinityGroupData) asyncRequests(
                response -> namespaces.getBookieAffinityGroup(response, testTenant, setBookieAffinityGroupNs));
        assertNull(bookieAffinityGroupDataResp);
    }

    @Test
    public void testSetAndDeleteNamespaceAntiAffinityGroup() throws Exception {
        // 1. create namespace with empty policies, namespace anti affinity group should be null
        String setNamespaceAntiAffinityGroupNs = "test-set-namespace-anti-affinity-group-ns";
        asyncRequests(
                response -> namespaces.createNamespace(response, testTenant, setNamespaceAntiAffinityGroupNs, null));
        String namespaceAntiAffinityGroupResp = (String) asyncRequests(
                response -> namespaces.getNamespaceAntiAffinityGroup(response, testTenant,
                        setNamespaceAntiAffinityGroupNs));
        assertNull(namespaceAntiAffinityGroupResp);

        // 2.set namespace anti affinity group
        String namespaceAntiAffinityGroupReq = "namespace-anti-affinity-group";
        asyncRequests(response -> namespaces.setNamespaceAntiAffinityGroup(response, testTenant,
                setNamespaceAntiAffinityGroupNs, namespaceAntiAffinityGroupReq));

        // 3.assert namespace anti affinity group
        namespaceAntiAffinityGroupResp = (String) asyncRequests(
                response -> namespaces.getNamespaceAntiAffinityGroup(response, testTenant,
                        setNamespaceAntiAffinityGroupNs));
        assertEquals(namespaceAntiAffinityGroupResp, namespaceAntiAffinityGroupReq);

        // 4.delete namespace anti affinity group
        asyncRequests(response -> namespaces.removeNamespaceAntiAffinityGroup(response, testTenant,
                setNamespaceAntiAffinityGroupNs));

        // 5.assert namespace anti affinity group
        namespaceAntiAffinityGroupResp = (String) asyncRequests(
                response -> namespaces.getNamespaceAntiAffinityGroup(response, testTenant,
                        setNamespaceAntiAffinityGroupNs));
        assertNull(namespaceAntiAffinityGroupResp);
    }

    @Test
    public void testGetClusterAntiAffinityNamespaces() throws Exception {
        // create 5 namespaces, 3 namespaces are set to the same namespace anti affinity group,
        // 2 namespaces are not set to any anti affinity group
        String namespaceWithAntiAffinity1 = "namespace-with-anti-affinity-1";
        String namespaceWithAntiAffinity2 = "namespace-with-anti-affinity-2";
        String namespaceWithAntiAffinity3 = "namespace-with-anti-affinity-3";
        String namespaceWithoutAntiAffinity1 = "namespace-without-anti-affinity-1";
        String namespaceWithoutAntiAffinity2 = "namespace-without-anti-affinity-2";

        // create namespaces
        List<String> allNamespaces =
                List.of(namespaceWithAntiAffinity1, namespaceWithAntiAffinity2, namespaceWithAntiAffinity3,
                        namespaceWithoutAntiAffinity1, namespaceWithoutAntiAffinity2);
        for (String namespace : allNamespaces) {
            asyncRequests(response -> namespaces.createNamespace(response, testTenant, namespace, null));
        }

        // set namespace anti affinity group
        String namespaceAntiAffinityGroupReq = "namespace-anti-affinity-group";
        List<String> namespacesWithAntiAffinityGroup =
                List.of(namespaceWithAntiAffinity1, namespaceWithAntiAffinity2, namespaceWithAntiAffinity3);
        for (String namespace : namespacesWithAntiAffinityGroup) {
            asyncRequests(response -> namespaces.setNamespaceAntiAffinityGroup(response, testTenant, namespace,
                    namespaceAntiAffinityGroupReq));
        }

        // assert namespace anti affinity group
        for (String namespace : namespacesWithAntiAffinityGroup) {
            String namespaceAntiAffinityGroupResp = (String) asyncRequests(
                    response -> namespaces.getNamespaceAntiAffinityGroup(response, testTenant, namespace));
            assertEquals(namespaceAntiAffinityGroupResp, namespaceAntiAffinityGroupReq);
        }

        // get namespaces in cluster of given anti affinity group
        List<String> namespacesResp = (List<String>) asyncRequests(
                response -> namespaces.getAntiAffinityNamespaces(response, testLocalCluster,
                        namespaceAntiAffinityGroupReq, testTenant));
        List<String> namespacesWithFullPath =
                namespacesWithAntiAffinityGroup.stream().map(ns -> NamespaceName.get(testTenant, ns))
                        .map(NamespaceName::toString).toList();
        assertEquals(namespacesResp, namespacesWithFullPath);
    }

    @Test
    public void testEnableMigrationAndDisableMigration() throws Exception {
        String enableMigrationGroupNs = "test-enable-migration-disable-migration-ns";
        asyncRequests(response -> namespaces.createNamespace(response, testTenant, enableMigrationGroupNs, null));

        // Enable migration
        asyncRequests(response -> namespaces.enableMigration(response, testTenant, enableMigrationGroupNs, true));
        Policies policiesResp = (Policies) asyncRequests(
                response -> namespaces.getPolicies(response, testTenant, enableMigrationGroupNs));
        assertTrue(policiesResp.migrated);

        // Disable migration
        asyncRequests(response -> namespaces.enableMigration(response, testTenant, enableMigrationGroupNs, false));
        policiesResp = (Policies) asyncRequests(
                response -> namespaces.getPolicies(response, testTenant, enableMigrationGroupNs));
        assertFalse(policiesResp.migrated);
    }

}

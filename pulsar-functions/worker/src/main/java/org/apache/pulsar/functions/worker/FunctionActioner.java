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
package org.apache.pulsar.functions.worker;

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.pulsar.common.functions.Utils.FILE;
import static org.apache.pulsar.common.functions.Utils.HTTP;
import static org.apache.pulsar.common.functions.Utils.hasPackageTypePrefix;
import static org.apache.pulsar.common.functions.Utils.isFunctionPackageUrlSupported;
import static org.apache.pulsar.functions.auth.FunctionAuthUtils.getFunctionAuthData;
import static org.apache.pulsar.functions.utils.FunctionCommon.getSinkType;
import static org.apache.pulsar.functions.utils.FunctionCommon.getSourceType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.io.MoreFiles;
import com.google.common.io.RecursiveDeleteOption;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.CustomLog;
import lombok.Data;
import org.apache.commons.lang3.StringUtils;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.io.BatchSourceConfig;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.functions.instance.InstanceConfig;
import org.apache.pulsar.functions.instance.InstanceUtils;
import org.apache.pulsar.functions.proto.ConsumerSpec;
import org.apache.pulsar.functions.proto.FunctionAuthenticationSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionMetaData;
import org.apache.pulsar.functions.proto.Instance;
import org.apache.pulsar.functions.proto.PackageLocationMetaData;
import org.apache.pulsar.functions.proto.SinkSpec;
import org.apache.pulsar.functions.proto.SourceSpec;
import org.apache.pulsar.functions.runtime.RuntimeFactory;
import org.apache.pulsar.functions.runtime.RuntimeSpawner;
import org.apache.pulsar.functions.utils.Actions;
import org.apache.pulsar.functions.utils.ClientApiResolver;
import org.apache.pulsar.functions.utils.FunctionCommon;
import org.apache.pulsar.functions.utils.FunctionConfigUtils;
import org.apache.pulsar.functions.utils.SourceConfigUtils;
import org.apache.pulsar.functions.utils.ValidatableFunctionPackage;
import org.apache.pulsar.functions.utils.io.Connector;

@Data
@CustomLog
public class FunctionActioner {

    // The function package and the transform function package can get the same file name, so each one is
    // downloaded to its own directory. Older versions download packages into the directory named by the
    // instance id, where one of these directories could take the path of a package file, so they are kept in
    // a sibling of that directory.
    private static final String INSTANCE_DOWNLOAD_DIRECTORY_SUFFIX = "-v2";
    private static final String PACKAGE_DOWNLOAD_DIRECTORY = "package";
    private static final String TRANSFORM_FUNCTION_PACKAGE_DOWNLOAD_DIRECTORY = "transform-function-package";

    private final WorkerConfig workerConfig;
    private final RuntimeFactory runtimeFactory;
    private final Namespace dlogNamespace;
    private final ConnectorsManager connectorsManager;
    private final FunctionsManager functionsManager;
    private final PulsarAdmin pulsarAdmin;
    private final PackageUrlValidator packageUrlValidator;

    public FunctionActioner(WorkerConfig workerConfig,
                            RuntimeFactory runtimeFactory,
                            Namespace dlogNamespace,
                            ConnectorsManager connectorsManager,
                            FunctionsManager functionsManager, PulsarAdmin pulsarAdmin,
                            PackageUrlValidator packageUrlValidator) {
        this.workerConfig = workerConfig;
        this.runtimeFactory = runtimeFactory;
        this.dlogNamespace = dlogNamespace;
        this.connectorsManager = connectorsManager;
        this.functionsManager = functionsManager;
        this.pulsarAdmin = pulsarAdmin;
        this.packageUrlValidator = packageUrlValidator;
    }


    public void startFunction(FunctionRuntimeInfo functionRuntimeInfo) {
        try {
            FunctionMetaData functionMetaData = functionRuntimeInfo.getFunctionInstance().getFunctionMetaData();
            FunctionDetails functionDetails = functionMetaData.getFunctionDetails();
            int instanceId = functionRuntimeInfo.getFunctionInstance().getInstanceId();

            log.info().attr("tenant", functionDetails.getTenant())
                    .attr("namespace", functionDetails.getNamespace())
                    .attr("functionName", functionDetails.getName())
                    .attr("instanceId", instanceId).log("Starting function");

            String packageFile;
            String transformFunctionPackageFile = null;

            PackageLocationMetaData pkgLocation = functionMetaData.getPackageLocation();
            PackageLocationMetaData transformFunctionPkgLocation =
                    functionMetaData.getTransformFunctionPackageLocation();

            if (runtimeFactory.externallyManaged()) {
                packageFile = pkgLocation.getPackagePath();
                transformFunctionPackageFile = transformFunctionPkgLocation.getPackagePath();
            } else {
                packageFile = getPackageFile(functionMetaData, functionDetails, instanceId, pkgLocation,
                        InstanceUtils.calculateSubjectType(functionDetails), PACKAGE_DOWNLOAD_DIRECTORY);
                if (!isEmpty(transformFunctionPkgLocation.getPackagePath())) {
                    transformFunctionPackageFile =
                            getPackageFile(functionMetaData, functionDetails, instanceId, transformFunctionPkgLocation,
                                    FunctionDetails.ComponentType.FUNCTION,
                                    TRANSFORM_FUNCTION_PACKAGE_DOWNLOAD_DIRECTORY);
                }
            }

            // Setup for batch sources if necessary
            setupBatchSource(functionDetails);

            RuntimeSpawner runtimeSpawner = getRuntimeSpawner(functionRuntimeInfo.getFunctionInstance(),
                    packageFile, transformFunctionPackageFile);
            functionRuntimeInfo.setRuntimeSpawner(runtimeSpawner);

            runtimeSpawner.start();
        } catch (Exception ex) {
            FunctionDetails details = functionRuntimeInfo.getFunctionInstance()
                    .getFunctionMetaData().getFunctionDetails();
            log.error().attr("tenant", details.getTenant())
                    .attr("namespace", details.getNamespace())
                    .attr("functionName", details.getName())
                    .exception(ex).log("Error starting function");
            functionRuntimeInfo.setStartupException(ex);
        }
    }

    private String getPackageFile(FunctionMetaData functionMetaData, FunctionDetails functionDetails, int instanceId,
                                  PackageLocationMetaData pkgLocation,
                                  FunctionDetails.ComponentType componentType, String downloadDirectoryName)
            throws URISyntaxException, IOException, ClassNotFoundException, PulsarAdminException {
        String packagePath = pkgLocation.getPackagePath();
        boolean isPkgUrlProvided = isFunctionPackageUrlSupported(packagePath);
        String packageFile;
        if (isPkgUrlProvided && packagePath.startsWith(FILE)) {
            if (!packageUrlValidator.isValidPackageUrl(componentType, packagePath)) {
                throw new IllegalArgumentException("Package URL " + packagePath + " is not valid");
            }
            // Package URLs may not be strict URIs; keep URL(String)'s lenient parsing.
            @SuppressWarnings("deprecation")
            URL url = new URL(packagePath);
            File pkgFile = new File(url.toURI());
            packageFile = pkgFile.getAbsolutePath();
        } else if (FunctionCommon.isFunctionCodeBuiltin(functionDetails, componentType)) {
            FunctionDetails functionDetailsCopy = new FunctionDetails();
            functionDetailsCopy.copyFrom(functionMetaData.getFunctionDetails());
            File pkgFile = getBuiltinArchive(componentType, functionDetailsCopy);
            packageFile = pkgFile.getAbsolutePath();
        } else {
            File pkgDir = new File(new File(workerConfig.getDownloadDirectory(),
                    getDownloadPackagePath(functionMetaData, instanceId)), downloadDirectoryName);
            pkgDir.mkdirs();
            File pkgFile = new File(
                    pkgDir,
                    new File(getDownloadFileName(functionMetaData.getFunctionDetails(),
                            pkgLocation)).getName());
            downloadFile(pkgFile, isPkgUrlProvided, functionMetaData, instanceId, pkgLocation, componentType);
            packageFile = pkgFile.getAbsolutePath();
        }
        return packageFile;
    }

    RuntimeSpawner getRuntimeSpawner(Instance instance, String packageFile,
                                     String transformFunctionPackageFile) {
        FunctionMetaData functionMetaData = instance.getFunctionMetaData();
        int instanceId = instance.getInstanceId();

        FunctionDetails functionDetailsCopy = new FunctionDetails();
        functionDetailsCopy.copyFrom(functionMetaData.getFunctionDetails());

        // check to make sure functionAuthenticationSpec has any data and authentication is enabled.
        // If not set to null, since for protobuf,
        // even if the field is not set its not going to be null. Have to use the "has" method to check
        FunctionAuthenticationSpec functionAuthenticationSpec = null;
        if (workerConfig.isAuthenticationEnabled() && instance.getFunctionMetaData().hasFunctionAuthSpec()) {
            functionAuthenticationSpec = instance.getFunctionMetaData().getFunctionAuthSpec();
        }

        InstanceConfig instanceConfig = createInstanceConfig(functionDetailsCopy,
                functionAuthenticationSpec,
                instanceId, workerConfig.getPulsarFunctionsCluster());

        RuntimeSpawner runtimeSpawner = new RuntimeSpawner(instanceConfig, packageFile,
                functionMetaData.getPackageLocation().getOriginalFileName(),
                transformFunctionPackageFile,
                functionMetaData.getTransformFunctionPackageLocation().getOriginalFileName(),
                runtimeFactory, workerConfig.getInstanceLivenessCheckFreqMs());

        return runtimeSpawner;
    }

    InstanceConfig createInstanceConfig(FunctionDetails functionDetails, FunctionAuthenticationSpec
            functionAuthSpec, int instanceId, String clusterName) {
        InstanceConfig instanceConfig = new InstanceConfig();
        instanceConfig.setFunctionDetails(functionDetails);
        // TODO: set correct function id and version when features implemented
        instanceConfig.setFunctionId(UUID.randomUUID().toString());
        instanceConfig.setTransformFunctionId(UUID.randomUUID().toString());
        instanceConfig.setFunctionVersion(UUID.randomUUID().toString());
        instanceConfig.setInstanceId(instanceId);
        instanceConfig.setMaxBufferedTuples(1024);
        instanceConfig.setPort(FunctionCommon.findAvailablePort());
        instanceConfig.setMetricsPort(FunctionCommon.findAvailablePort());
        instanceConfig.setClusterName(clusterName);
        instanceConfig.setFunctionAuthenticationSpec(functionAuthSpec);
        instanceConfig.setMaxPendingAsyncRequests(workerConfig.getMaxPendingAsyncRequests());
        instanceConfig.setExposePulsarAdminClientEnabled(workerConfig.isExposeAdminClientEnabled());
        if (workerConfig.getAdditionalJavaRuntimeArguments() != null) {
            instanceConfig.setAdditionalJavaRuntimeArguments(workerConfig.getAdditionalJavaRuntimeArguments());
        }
        instanceConfig.setIgnoreUnknownConfigFields(workerConfig.isIgnoreUnknownConfigFields());
        instanceConfig.setPulsarClientMemoryLimit(functionDetails.hasPulsarClientMemoryLimit()
                ? FunctionConfigUtils.convertPulsarClientMemoryLimit(functionDetails.getPulsarClientMemoryLimit())
                : workerConfig.getPulsarClientMemoryLimit());
        return instanceConfig;
    }

    private void downloadFile(File pkgFile, boolean isPkgUrlProvided, FunctionMetaData functionMetaData,
                              int instanceId, PackageLocationMetaData pkgLocation,
                              FunctionDetails.ComponentType componentType)
            throws IOException, PulsarAdminException {

        FunctionDetails details = functionMetaData.getFunctionDetails();
        File pkgDir = pkgFile.getParentFile();

        if (pkgFile.exists()) {
            log.warn().attr("pkgFile", pkgFile).log("Function package exists already, deleting it");
            pkgFile.delete();
        }

        File tempPkgFile;
        do {
            tempPkgFile = new File(
                    pkgDir,
                    pkgFile.getName() + "." + instanceId + "." + UUID.randomUUID());
        } while (tempPkgFile.exists() || !tempPkgFile.createNewFile());
        String pkgLocationPath = pkgLocation.getPackagePath();
        boolean downloadFromHttp = isPkgUrlProvided && pkgLocationPath.startsWith(HTTP);
        boolean downloadFromPackageManagementService = isPkgUrlProvided && hasPackageTypePrefix(pkgLocationPath);
        log.info().attr("tenant", details.getTenant())
                .attr("namespace", details.getNamespace())
                .attr("functionName", details.getName())
                .attr("pkgFile", tempPkgFile)
                .attr("source", downloadFromHttp ? pkgLocationPath : pkgLocation)
                .log("Function package file will be downloaded");

        long downloadStartMs = System.currentTimeMillis();
        if (downloadFromHttp) {
            if (!packageUrlValidator.isValidPackageUrl(componentType, pkgLocationPath)) {
                throw new IllegalArgumentException("Package URL " + pkgLocationPath + " is not valid");
            }
            FunctionCommon.downloadFromHttpUrl(pkgLocationPath, tempPkgFile);
        } else if (downloadFromPackageManagementService) {
            getPulsarAdmin().packages().download(pkgLocationPath, tempPkgFile.getPath());
        } else {
            try (FileOutputStream tempPkgFos = new FileOutputStream(tempPkgFile)) {
                WorkerUtils.downloadFromBookkeeper(
                        dlogNamespace,
                        tempPkgFos,
                        pkgLocationPath);
            }
        }
        log.info().attr("tenant", details.getTenant())
                .attr("namespace", details.getNamespace())
                .attr("functionName", details.getName())
                .attr("pkgFile", tempPkgFile)
                .attr("sizeBytes", tempPkgFile.length())
                .attr("durationMs", System.currentTimeMillis() - downloadStartMs)
                .log("Function package file downloaded");

        try {
            // create a hardlink, if there are two concurrent createLink operations, one will fail.
            // this ensures one instance will successfully download the package.
            try {
                Files.createLink(
                        Paths.get(pkgFile.toURI()),
                        Paths.get(tempPkgFile.toURI()));
                log.info().attr("source", tempPkgFile)
                        .attr("target", pkgFile)
                        .log("Function package file is linked");
            } catch (FileAlreadyExistsException faee) {
                // file already exists
                log.warn().attr("source", pkgLocation)
                        .attr("pkgFile", pkgFile)
                        .log("Function package has been downloaded");
            }
        } finally {
            tempPkgFile.delete();
        }

        if (details.getRuntime() == FunctionDetails.Runtime.GO && !pkgFile.canExecute()) {
            pkgFile.setExecutable(true);
            log.info().attr("pkgFile", pkgFile)
                    .log("Golang function package file is set to executable");
        }
    }

    private void cleanupFunctionFiles(FunctionRuntimeInfo functionRuntimeInfo) {
        Instance instance = functionRuntimeInfo.getFunctionInstance();
        FunctionMetaData functionMetaData = instance.getFunctionMetaData();
        // clean up function package
        File pkgDir = new File(
                workerConfig.getDownloadDirectory(),
                getDownloadPackagePath(functionMetaData, instance.getInstanceId()));

        if (pkgDir.exists()) {
            try {
                MoreFiles.deleteRecursively(
                        Paths.get(pkgDir.toURI()), RecursiveDeleteOption.ALLOW_INSECURE);
            } catch (IOException e) {
                log.warn().attr("function",
                        FunctionCommon.getFullyQualifiedName(
                                functionMetaData.getFunctionDetails()))
                        .exception(e).log("Failed to delete package for function");
            }
        }
    }

    public void stopFunction(FunctionRuntimeInfo functionRuntimeInfo) {
        Instance instance = functionRuntimeInfo.getFunctionInstance();
        FunctionMetaData functionMetaData = instance.getFunctionMetaData();
        FunctionDetails details = functionMetaData.getFunctionDetails();
        log.info().attr("tenant", details.getTenant())
                .attr("namespace", details.getNamespace())
                .attr("functionName", details.getName())
                .attr("instanceId", instance.getInstanceId())
                .log("Stopping function");
        if (functionRuntimeInfo.getRuntimeSpawner() != null) {
            functionRuntimeInfo.getRuntimeSpawner().close();
            functionRuntimeInfo.setRuntimeSpawner(null);
        }

        cleanupFunctionFiles(functionRuntimeInfo);
    }

    public void terminateFunction(FunctionRuntimeInfo functionRuntimeInfo) {
        FunctionDetails details = functionRuntimeInfo.getFunctionInstance().getFunctionMetaData().getFunctionDetails();
        String fqfn = FunctionCommon.getFullyQualifiedName(details);
        log.info().attr("function", fqfn)
                .attr("instanceId",
                        functionRuntimeInfo.getFunctionInstance()
                                .getInstanceId())
                .log("Terminating function");

        if (functionRuntimeInfo.getRuntimeSpawner() != null) {
            functionRuntimeInfo.getRuntimeSpawner().close();

            // cleanup any auth data cached
            if (workerConfig.isAuthenticationEnabled()) {
                functionRuntimeInfo.getRuntimeSpawner()
                        .getRuntimeFactory().getAuthProvider().ifPresent(functionAuthProvider -> {
                            try {
                                log.info().attr("function", fqfn)
                                        .attr("instanceId",
                                                functionRuntimeInfo
                                                        .getFunctionInstance()
                                                        .getInstanceId())
                                        .log("Cleaning up authentication data for function");
                                functionAuthProvider
                                        .cleanUpAuthData(
                                                details,
                                                Optional.ofNullable(getFunctionAuthData(
                                                        Optional.ofNullable(
                                                        functionRuntimeInfo.getRuntimeSpawner().getInstanceConfig()
                                                                .getFunctionAuthenticationSpec()))));

                            } catch (Exception e) {
                                log.error().attr("function", fqfn)
                                    .exception(e)
                                    .log("Failed to cleanup auth data for function");
                            }
                        });
            }
            functionRuntimeInfo.setRuntimeSpawner(null);
        }

        cleanupFunctionFiles(functionRuntimeInfo);
    }

    /**
     * Deletes the subscriptions of a terminated function and its batch source's resources. It retries for up to 10 s
     * while an instance on another worker still uses a subscription, so it must not run on a thread that processes
     * assignments.
     */
    public void cleanupTerminatedFunction(FunctionDetails details) {
        String fqfn = FunctionCommon.getFullyQualifiedName(details);

        //cleanup subscriptions
        if (details.getSource().isCleanupSubscription()) {
            details.getSource().forEachInputSpecs((topic, consumerSpec) -> {
                if (!isInTenant(topic, details.getTenant())) {
                    // subscriptions on topics of other tenants are left to that tenant to manage
                    log.debug().attr("function", fqfn).attr("topic", topic)
                            .log("Skipping subscription cleanup for an input topic outside the function's tenant");
                    return;
                }
                String subscriptionName = isBlank(details.getSource().getSubscriptionName())
                        ? InstanceUtils.getDefaultSubscriptionName(details)
                        : details.getSource().getSubscriptionName();

                deleteSubscription(topic, consumerSpec, subscriptionName,
                        details.getClientApi() == FunctionDetails.ClientApi.V5,
                        String.format("Cleaning up subscriptions for function %s", fqfn));
            });
        }

        // clean up done for batch sources if necessary
        cleanupBatchSource(details);
    }

    private static boolean isInTenant(String topic, String tenant) {
        try {
            return TopicName.get(topic).getTenant().equals(tenant);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private void deleteSubscription(String topic, ConsumerSpec consumerSpec,
                                    String subscriptionName, boolean usesClientV5, String msg) {
        try {
            Actions.newBuilder()
                    .addAction(
                      Actions.Action.builder()
                        .actionName(msg)
                        .numRetries(10)
                        .sleepBetweenInvocationsMs(1000)
                        .supplier(
                          getDeleteSubscriptionSupplier(topic,
                            consumerSpec.isIsRegexPattern(),
                            subscriptionName, usesClientV5)
                        )
                        .build())
                    .run();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    /**
     * Returns the scalable topic that a {@code persistent://} topic was migrated to, or {@code null} if it was not
     * migrated. The V5 client keeps consuming a migrated input under its {@code persistent://} name, so the
     * subscription to delete is the scalable topic's, which spans the legacy topic and the new segments.
     */
    private String migratedScalableTopic(String topic) throws PulsarAdminException {
        TopicName topicName = TopicName.get(TopicName.get(topic).getPartitionedTopicName());
        String scalableTopic = TopicDomain.topic.value() + "://" + topicName.getNamespace() + "/"
                + topicName.getLocalName();
        try {
            pulsarAdmin.scalableTopics().getMetadata(scalableTopic);
            return scalableTopic;
        } catch (PulsarAdminException.NotFoundException e) {
            return null;
        }
    }

    private Supplier<Actions.ActionResult> getDeleteSubscriptionSupplier(
      String topic, boolean isRegex, String subscriptionName) {
        return getDeleteSubscriptionSupplier(topic, isRegex, subscriptionName, false);
    }

    /**
     * @param usesClientV5 whether the component reads its inputs with the V5 client, which follows a
     *                     {@code persistent://} input that PIP-475 has migrated to a scalable topic
     */
    private Supplier<Actions.ActionResult> getDeleteSubscriptionSupplier(
      String topic, boolean isRegex, String subscriptionName, boolean usesClientV5) {
        return () -> {
            String scalableTopic = null;
            try {
                if (!isRegex) {
                    scalableTopic = ClientApiResolver.isScalableTopic(topic) ? topic
                            : usesClientV5 ? migratedScalableTopic(topic) : null;
                }
            } catch (PulsarAdminException e) {
                // Retry the lookup before deleting anything. The persistent subscription may be only one segment.
                String errorMsg = e.getHttpError() != null ? e.getHttpError() : e.getMessage();
                return Actions.ActionResult.builder()
                        .success(false)
                        .errorMsg("Failed to check whether " + topic + " was migrated to a scalable topic: " + errorMsg)
                        .build();
            }
            try {
                if (isRegex) {
                    pulsarAdmin.namespaces().unsubscribeNamespace(TopicName
                      .get(topic).getNamespace(), subscriptionName);
                } else if (scalableTopic != null) {
                    // a scalable topic's subscription spans its segments and its consumer group
                    pulsarAdmin.scalableTopics().deleteSubscription(scalableTopic, subscriptionName);
                } else {
                    pulsarAdmin.topics().deleteSubscription(topic,
                      subscriptionName);
                }
            } catch (PulsarAdminException e) {
                if (e instanceof PulsarAdminException.NotFoundException) {
                    return Actions.ActionResult.builder()
                      .success(true)
                      .build();
                } else {
                    // for debugging purposes
                    List<Map<String, String>> existingConsumers = Collections.emptyList();
                    SubscriptionStats sub = null;
                    try {
                        TopicStats stats = pulsarAdmin.topics().getStats(topic);
                        sub = stats.getSubscriptions().get(subscriptionName);
                        if (sub != null) {
                            existingConsumers = sub.getConsumers().stream()
                              .map(consumerStats -> consumerStats.getMetadata())
                              .collect(Collectors.toList());
                        }
                    } catch (PulsarAdminException e1) {

                    }

                    String errorMsg = e.getHttpError() != null ? e.getHttpError() : e.getMessage();
                    String finalErrorMsg;
                    if (sub != null) {
                        try {
                            finalErrorMsg = String.format("%s - existing consumers: %s",
                              errorMsg, ObjectMapperFactory.getMapper().writer().writeValueAsString(sub));
                        } catch (JsonProcessingException jsonProcessingException) {
                            finalErrorMsg = errorMsg;
                        }
                    } else {
                        finalErrorMsg = errorMsg;
                    }
                    return Actions.ActionResult.builder()
                      .success(false)
                      .errorMsg(finalErrorMsg)
                      .build();
                }
            }

            return Actions.ActionResult.builder()
              .success(true)
              .build();
        };
    }

    private Supplier<Actions.ActionResult> getDeleteTopicSupplier(String topic) {
        return () -> {
            try {
                pulsarAdmin.topics().delete(topic, true);
            } catch (PulsarAdminException e) {
                if (e instanceof PulsarAdminException.NotFoundException) {
                    return Actions.ActionResult.builder()
                      .success(true)
                      .build();
                } else {
                    // for debugging purposes
                    TopicStats stats = null;
                    try {
                        stats = pulsarAdmin.topics().getStats(topic);
                    } catch (PulsarAdminException e1) {

                    }

                    String errorMsg = e.getHttpError() != null ? e.getHttpError() : e.getMessage();
                    String finalErrorMsg;
                    if (stats != null) {
                        try {
                            finalErrorMsg = String.format("%s - topic stats: %s",
                              errorMsg, ObjectMapperFactory.getMapper().writer().writeValueAsString(stats));
                        } catch (JsonProcessingException jsonProcessingException) {
                            finalErrorMsg = errorMsg;
                        }
                    } else {
                        finalErrorMsg = errorMsg;
                    }

                    return Actions.ActionResult.builder()
                      .success(false)
                      .errorMsg(finalErrorMsg)
                      .build();
                }
            }

            return Actions.ActionResult.builder()
              .success(true)
              .build();
        };
    }

    private String getDownloadPackagePath(FunctionMetaData functionMetaData, int instanceId) {
        return StringUtils.join(
                new String[]{
                        functionMetaData.getFunctionDetails().getTenant(),
                        functionMetaData.getFunctionDetails().getNamespace(),
                        functionMetaData.getFunctionDetails().getName(),
                        instanceId + INSTANCE_DOWNLOAD_DIRECTORY_SUFFIX,
                },
                File.separatorChar);
    }

    private File getBuiltinArchive(FunctionDetails.ComponentType componentType, FunctionDetails functionDetails)
            throws IOException, ClassNotFoundException {
        if (componentType == FunctionDetails.ComponentType.SOURCE && functionDetails.hasSource()) {
            SourceSpec sourceSpec = functionDetails.getSource();
            if (!StringUtils.isEmpty(sourceSpec.getBuiltin())) {
                Connector connector = connectorsManager.getConnector(sourceSpec.getBuiltin());
                File archive = connector.getArchivePath().toFile();
                String sourceClass = connector.getConnectorDefinition().getSourceClass();
                functionDetails.getSource().setClassName(sourceClass);

                fillSourceTypeClass(functionDetails, connector.getConnectorFunctionPackage(), sourceClass);
                return archive;
            }
        }

        if (componentType == FunctionDetails.ComponentType.SINK && functionDetails.hasSink()) {
            SinkSpec sinkSpec = functionDetails.getSink();
            if (!StringUtils.isEmpty(sinkSpec.getBuiltin())) {
                Connector connector = connectorsManager.getConnector(sinkSpec.getBuiltin());

                File archive = connector.getArchivePath().toFile();
                String sinkClass = connector.getConnectorDefinition().getSinkClass();
                functionDetails.getSink().setClassName(sinkClass);

                fillSinkTypeClass(functionDetails, connector.getConnectorFunctionPackage(), sinkClass);
                return archive;
            }
        }

        if (componentType == FunctionDetails.ComponentType.FUNCTION
                && !StringUtils.isEmpty(functionDetails.getBuiltin())) {
            return functionsManager.getFunctionArchive(functionDetails.getBuiltin()).toFile();
        }

        throw new IOException("Could not find built in archive definition");
    }

    private void fillSourceTypeClass(FunctionDetails functionDetails,
                                     ValidatableFunctionPackage functionPackage, String className) {
        String typeArg = getSourceType(className, functionPackage.getTypePool()).asErasure().getName();

        functionDetails.getSource().setTypeClassName(typeArg);

        if (!functionDetails.hasSink() || StringUtils.isEmpty(functionDetails.getSink().getTypeClassName())) {
            functionDetails.setSink().setTypeClassName(typeArg);
        }
    }

    private void fillSinkTypeClass(FunctionDetails functionDetails,
                                   ValidatableFunctionPackage functionPackage, String className) {
        String typeArg = getSinkType(className, functionPackage.getTypePool()).asErasure().getName();

        functionDetails.getSink().setTypeClassName(typeArg);

        if (!functionDetails.hasSource() || StringUtils.isEmpty(functionDetails.getSource().getTypeClassName())) {
            functionDetails.getSource().setTypeClassName(typeArg);
        }
    }

    private static String getDownloadFileName(FunctionDetails functionDetails,
                                             PackageLocationMetaData packageLocation) {
        if (!org.apache.commons.lang3.StringUtils.isEmpty(packageLocation.getOriginalFileName())) {
            return packageLocation.getOriginalFileName();
        }
        String[] hierarchy = functionDetails.getClassName().split("\\.");
        String fileName;
        if (hierarchy.length <= 0) {
            fileName = functionDetails.getClassName();
        } else if (hierarchy.length == 1) {
            fileName =  hierarchy[0];
        } else {
            fileName = hierarchy[hierarchy.length - 2];
        }
        switch (functionDetails.getRuntime()) {
            case JAVA:
                return fileName + ".jar";
            case PYTHON:
                return fileName + ".py";
            case GO:
                return fileName + ".go";
            default:
                throw new RuntimeException("Unknown runtime " + functionDetails.getRuntime());
        }
    }

    private void setupBatchSource(FunctionDetails functionDetails) {
        if (isBatchSource(functionDetails)) {

            String intermediateTopicName = SourceConfigUtils.computeBatchSourceIntermediateTopicName(
              functionDetails.getTenant(), functionDetails.getNamespace(), functionDetails.getName()).toString();

            String intermediateTopicSubscription = SourceConfigUtils.computeBatchSourceInstanceSubscriptionName(
              functionDetails.getTenant(), functionDetails.getNamespace(), functionDetails.getName());
            String fqfn = FunctionCommon.getFullyQualifiedName(
              functionDetails.getTenant(), functionDetails.getNamespace(), functionDetails.getName());
            try {
                Actions.newBuilder()
                  .addAction(
                    Actions.Action.builder()
                      .actionName(String.format("Creating intermediate topic"
                                      + "%s with subscription %s for Batch Source %s",
                        intermediateTopicName, intermediateTopicSubscription, fqfn))
                      .numRetries(10)
                      .sleepBetweenInvocationsMs(1000)
                      .supplier(() -> {
                          try {
                              pulsarAdmin.topics().createSubscription(intermediateTopicName,
                                      intermediateTopicSubscription, MessageId.latest);
                              return Actions.ActionResult.builder()
                                .success(true)
                                .build();
                          } catch (PulsarAdminException.ConflictException e) {
                              // topic and subscription already exists so just continue
                              return Actions.ActionResult.builder()
                                .success(true)
                                .build();
                          } catch (Exception e) {
                              return Actions.ActionResult.builder()
                                .errorMsg(e.getMessage())
                                .success(false)
                                .build();
                          }
                      })
                      .build())
                  .run();
            } catch (InterruptedException e) {
                log.error().exception(e)
                        .log("Error setting up instance subscription for intermediate topic");
                throw new RuntimeException(e);
            }
        }
    }

    private void cleanupBatchSource(FunctionDetails functionDetails) {
        if (isBatchSource(functionDetails)) {
            // clean up intermediate topic
            String intermediateTopicName = SourceConfigUtils
                    .computeBatchSourceIntermediateTopicName(functionDetails.getTenant(),
              functionDetails.getNamespace(), functionDetails.getName()).toString();
            String intermediateTopicSubscription = SourceConfigUtils.computeBatchSourceInstanceSubscriptionName(
              functionDetails.getTenant(), functionDetails.getNamespace(), functionDetails.getName());
            String fqfn = FunctionCommon.getFullyQualifiedName(functionDetails);
            try {
                Actions.newBuilder()
                  .addAction(
                    // Unsubscribe and allow time for consumers to close
                    Actions.Action.builder()
                      .actionName(String.format("Removing intermediate topic subscription %s for Batch Source %s",
                        intermediateTopicSubscription, fqfn))
                      .numRetries(10)
                      .sleepBetweenInvocationsMs(1000)
                      .supplier(
                        getDeleteSubscriptionSupplier(intermediateTopicName,
                          false,
                          intermediateTopicSubscription)
                      )
                      .build())
                  .addAction(
                    // Delete topic forcibly regardless whether unsubscribe succeeded or not
                    Actions.Action.builder()
                    .actionName(String.format("Deleting intermediate topic %s for Batch Source %s",
                      intermediateTopicName, fqfn))
                    .numRetries(10)
                    .sleepBetweenInvocationsMs(1000)
                    .supplier(getDeleteTopicSupplier(intermediateTopicName))
                    .build())
                  .run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }
    }

    private static boolean isBatchSource(FunctionDetails functionDetails) {
        if (InstanceUtils.calculateSubjectType(functionDetails) == FunctionDetails.ComponentType.SOURCE) {
            String fqfn = FunctionCommon.getFullyQualifiedName(functionDetails);
            Map<String, Object> configMap = SourceConfigUtils.extractSourceConfig(functionDetails.getSource(), fqfn);
            if (configMap != null) {
                BatchSourceConfig batchSourceConfig = SourceConfigUtils.extractBatchSourceConfig(configMap);
                if (batchSourceConfig != null) {
                    return true;
                }
            }
        }
        return false;
    }
}

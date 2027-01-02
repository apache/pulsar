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
package org.apache.pulsar.common.util;

import java.util.List;
import org.apache.commons.lang3.StringUtils;

/**
 * Utilities for handling BookKeeper metadata service URIs.
 */
public final class BookKeeperMetadataServiceUriUtils {
    private static final String METADATA_STORE_SCHEME = "metadata-store:";
    private static final String ZOOKEEPER_SCHEME = "zk:";
    private static final String ZOOKEEPER_METADATA_SERVICE_URI_PREFIX = "zk+null://";
    private static final String DEFAULT_ZK_LEDGERS_ROOT_PATH = "/ledgers";
    private static final List<String> NON_ZOOKEEPER_METADATA_STORE_SCHEMES = List.of(
            "etcd:", "memory:", "oxia:", "rocksdb:");

    private BookKeeperMetadataServiceUriUtils() {
    }

    /**
     * Converts a ZooKeeper-backed {@code metadata-store:} BookKeeper metadata service URI into an equivalent
     * hierarchical {@code zk+null://} URI. Other URIs are returned unchanged.
     *
     * <p>The BookKeeper driver for {@code metadata-store:zk:...} treats the path after the hosts as the metadata
     * store chroot and uses the default {@code /ledgers} root path inside that store. Classic ZooKeeper-based
     * clients such as DistributedLog do not use that driver, so the returned URI contains the effective path in
     * ZooKeeper.
     *
     * @throws IllegalArgumentException if the URI is not a valid ZooKeeper-backed metadata store URI
     */
    public static String normalizeToZooKeeperMetadataServiceUri(String metadataServiceUri) {
        if (metadataServiceUri == null || !metadataServiceUri.startsWith(METADATA_STORE_SCHEME)) {
            return metadataServiceUri;
        }

        String metadataStoreUrl = metadataServiceUri.substring(METADATA_STORE_SCHEME.length());
        int queryStart = metadataStoreUrl.indexOf('?');
        if (queryStart >= 0) {
            metadataStoreUrl = metadataStoreUrl.substring(0, queryStart);
        }
        if (metadataStoreUrl.isEmpty()) {
            throw invalidUri(metadataServiceUri, "the metadata store URL is missing");
        }
        if (metadataStoreUrl.startsWith(ZOOKEEPER_SCHEME)) {
            metadataStoreUrl = metadataStoreUrl.substring(ZOOKEEPER_SCHEME.length());
        } else if (isNonZooKeeperMetadataStoreUrl(metadataStoreUrl)) {
            throw new IllegalArgumentException("Unsupported BookKeeper metadata service URI '" + metadataServiceUri
                    + "': DistributedLog requires a ZooKeeper-backed metadata-store URI, for example "
                    + "'metadata-store:zk:zk1:2181/ledgers'");
        }
        if (metadataStoreUrl.isEmpty() || metadataStoreUrl.startsWith("/")) {
            throw invalidUri(metadataServiceUri, "the ZooKeeper host list is missing");
        }

        int pathIndex = metadataStoreUrl.indexOf('/');
        String zkServers;
        String chrootPath;
        if (pathIndex >= 0) {
            zkServers = metadataStoreUrl.substring(0, pathIndex);
            chrootPath = metadataStoreUrl.substring(pathIndex);
        } else {
            zkServers = metadataStoreUrl;
            chrootPath = "";
        }
        zkServers = zkServers.replace(';', ',');
        if (StringUtils.isBlank(zkServers) || StringUtils.containsWhitespace(zkServers)) {
            throw invalidUri(metadataServiceUri, "the ZooKeeper host list is invalid");
        }
        while (chrootPath.endsWith("/")) {
            chrootPath = chrootPath.substring(0, chrootPath.length() - 1);
        }

        return ZOOKEEPER_METADATA_SERVICE_URI_PREFIX + zkServers + chrootPath + DEFAULT_ZK_LEDGERS_ROOT_PATH;
    }

    private static boolean isNonZooKeeperMetadataStoreUrl(String metadataStoreUrl) {
        if (metadataStoreUrl.contains("://")) {
            return true;
        }
        for (String scheme : NON_ZOOKEEPER_METADATA_STORE_SCHEMES) {
            if (metadataStoreUrl.startsWith(scheme)) {
                return true;
            }
        }
        return false;
    }

    private static IllegalArgumentException invalidUri(String metadataServiceUri, String reason) {
        return new IllegalArgumentException(
                "Invalid BookKeeper metadata-store URI '" + metadataServiceUri + "': " + reason);
    }
}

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
package org.apache.bookkeeper.mledger.offload.opendal.impl;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.apache.opendal.Metadata;

/**
 * Key naming and format-version metadata helpers wire-compatible with Pulsar's
 * existing {@code tiered-storage/jcloud} object layout.
 */
public final class OpenDALDataBlockUtils {

    public static final String METADATA_FORMAT_VERSION_KEY = "S3ManagedLedgerOffloaderFormatVersion";
    public static final String METADATA_FORMAT_VERSION_KEY_LOWER =
            METADATA_FORMAT_VERSION_KEY.toLowerCase(Locale.ROOT);
    public static final String CURRENT_VERSION = String.valueOf(1);

    private OpenDALDataBlockUtils() {
    }

    public static String dataBlockOffloadKey(long ledgerId, UUID uuid) {
        return String.format("%s-ledger-%d", uuid.toString(), ledgerId);
    }

    public static String indexBlockOffloadKey(long ledgerId, UUID uuid) {
        return String.format("%s-ledger-%d-index", uuid.toString(), ledgerId);
    }

    public static String indexBlockOffloadKey(UUID uuid) {
        return String.format("%s-index", uuid.toString());
    }

    /**
     * Build lowercase-keyed user metadata containing the format version marker,
     * matching the normalization performed by jclouds.
     */
    public static Map<String, String> buildObjectUserMetadata(Map<String, String> baseMetadata,
                                                              Map<String, String> extraMetadata,
                                                              String role) {
        Map<String, String> merged = new HashMap<>();
        if (baseMetadata != null) {
            baseMetadata.forEach((k, v) -> {
                if (k != null && v != null) {
                    merged.put(k.toLowerCase(Locale.ROOT), v);
                }
            });
        }
        if (extraMetadata != null) {
            extraMetadata.forEach((k, v) -> {
                if (k != null && v != null) {
                    merged.put(k.toLowerCase(Locale.ROOT), v);
                }
            });
        }
        if (role != null) {
            merged.put("role", role);
        }
        merged.put(METADATA_FORMAT_VERSION_KEY_LOWER, CURRENT_VERSION);
        return merged;
    }

    /**
     * Validate the format version stored in OpenDAL {@link Metadata#userMetadata}.
     */
    public static void checkVersion(String key, Metadata metadata) throws IOException {
        Map<String, String> userMeta = metadata != null ? metadata.userMetadata : null;
        String version = null;
        if (userMeta != null) {
            version = userMeta.get(METADATA_FORMAT_VERSION_KEY_LOWER);
            if (version == null) {
                version = userMeta.get(METADATA_FORMAT_VERSION_KEY);
            }
        }
        if (!CURRENT_VERSION.equals(version)) {
            throw new IOException(String.format("Invalid object version %s for %s, expect %s",
                    version, key, CURRENT_VERSION));
        }
    }

    public static Long parseLedgerId(String name) {
        if (name == null || name.isEmpty()) {
            return null;
        }
        if (name.endsWith("-index")) {
            name = name.substring(0, name.length() - "-index".length());
        }
        int pos = name.indexOf("-ledger-");
        if (pos < 0) {
            return null;
        }
        try {
            return Long.parseLong(name.substring(pos + 8));
        } catch (NumberFormatException err) {
            return null;
        }
    }

    public static String parseContextUuid(String name, Long ledgerId) {
        if (ledgerId == null || name == null) {
            return null;
        }
        int pos = name.indexOf("-ledger-" + ledgerId);
        if (pos <= 0) {
            return null;
        }
        return name.substring(0, pos);
    }
}

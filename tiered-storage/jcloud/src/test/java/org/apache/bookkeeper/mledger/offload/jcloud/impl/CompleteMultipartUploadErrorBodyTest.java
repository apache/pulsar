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
package org.apache.bookkeeper.mledger.offload.jcloud.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.offload.jcloud.provider.JCloudBlobStoreProvider;
import org.apache.bookkeeper.mledger.offload.jcloud.provider.TieredStorageConfiguration;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * S3 can answer CompleteMultipartUpload with HTTP 200 and an error document in the body, see
 * https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html. S3 creates no object in
 * that case, so the offload must fail.
 *
 * <p>The test uses the aws-s3 driver with a local HTTP server in the place of S3.
 */
public class CompleteMultipartUploadErrorBodyTest extends BlobStoreManagedLedgerOffloaderBase {

    private static final String S3_BUCKET = "offload-bucket";
    private static final String UPLOAD_ID = "upload-1";
    private static final String REGIONS_PROPERTY = "jclouds.regions";
    private static final String REGION_ENDPOINT_PROPERTY = "jclouds.region.us-east-1.endpoint";

    // jclouds reads the ETag of the rejected part from this document as the ETag of the object
    private static final String ENTITY_TOO_SMALL = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            + "<Error><Code>EntityTooSmall</Code>"
            + "<Message>Your proposed upload is smaller than the minimum allowed size</Message>"
            + "<ProposedSize>680</ProposedSize><MinSizeAllowed>5242880</MinSizeAllowed>"
            + "<PartNumber>1</PartNumber><ETag>9cf0c0fe854ac3b4e28902d3af4c6472</ETag>"
            + "<RequestId>R1</RequestId><HostId>H1</HostId></Error>";

    // The example "Error specified in body" of the AWS API reference. jclouds reads no ETag from it
    private static final String INTERNAL_ERROR = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\n"
            + "<Error><Code>InternalError</Code>"
            + "<Message>We encountered an internal error. Please try again.</Message>"
            + "<RequestId>656c76696e6727732072657175657374</RequestId>"
            + "<HostId>Uuag1LuByRx9e6j5Onimru9pO4ZVKnJ2Qz7/C1NPcfTWAtRPfTaOFg==</HostId></Error>";

    private final LedgerOffloaderStats offloaderStats = LedgerOffloaderStats.create(false, false, null, 0);
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private volatile String completeMultipartUploadBody;
    private String previousRegions;
    private String previousRegionEndpoint;

    CompleteMultipartUploadErrorBodyTest() throws Exception {
        super();
    }

    @BeforeClass
    public void startS3() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        // TieredStorageConfiguration copies the jclouds.* system properties. With one region, the aws-s3 driver
        // does not ask s3.amazonaws.com for the region of the bucket
        previousRegions = System.setProperty(REGIONS_PROPERTY, "us-east-1");
        previousRegionEndpoint = System.setProperty(REGION_ENDPOINT_PROPERTY, endpoint());
    }

    @AfterClass(alwaysRun = true)
    public void stopS3() {
        restoreProperty(REGIONS_PROPERTY, previousRegions);
        restoreProperty(REGION_ENDPOINT_PROPERTY, previousRegionEndpoint);
        if (server != null) {
            server.stop(0);
        }
    }

    private static void restoreProperty(String name, String previousValue) {
        if (previousValue == null) {
            System.clearProperty(name);
        } else {
            System.setProperty(name, previousValue);
        }
    }

    private String endpoint() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();
        String query = exchange.getRequestURI().getRawQuery();
        exchange.getRequestBody().readAllBytes();
        requests.add(method + " " + path + (query == null ? "" : "?" + query));

        if (method.equals("POST") && "uploads".equals(query)) {
            reply(exchange, 200, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult>"
                    + "<Bucket>" + S3_BUCKET + "</Bucket><Key>" + path.substring(S3_BUCKET.length() + 2) + "</Key>"
                    + "<UploadId>" + UPLOAD_ID + "</UploadId></InitiateMultipartUploadResult>");
        } else if (method.equals("POST")) {
            // CompleteMultipartUpload: S3 has sent 200 OK before the request fails, and it creates no object
            reply(exchange, 200, completeMultipartUploadBody);
        } else if (method.equals("PUT")) {
            exchange.getResponseHeaders().add("ETag", "\"0123456789abcdef0123456789abcdef\"");
            reply(exchange, 200, "");
        } else if (method.equals("DELETE")) {
            reply(exchange, 204, "");
        } else {
            // No object exists in the bucket
            reply(exchange, 404, "");
        }
    }

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0) {
            exchange.sendResponseHeaders(status, -1);
        } else {
            exchange.getResponseHeaders().add("Content-Type", "application/xml");
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
        exchange.close();
    }

    private BlobStoreManagedLedgerOffloader s3Offloader() throws IOException {
        Map<String, String> properties = new HashMap<>();
        properties.put(TieredStorageConfiguration.BLOB_STORE_PROVIDER_KEY, JCloudBlobStoreProvider.AWS_S3.getDriver());
        properties.put("managedLedgerOffloadBucket", S3_BUCKET);
        properties.put("managedLedgerOffloadServiceEndpoint", endpoint());
        properties.put(TieredStorageConfiguration.S3_ID_FIELD, "access-key");
        properties.put(TieredStorageConfiguration.S3_SECRET_FIELD, "secret-key");
        return BlobStoreManagedLedgerOffloader.create(TieredStorageConfiguration.create(properties),
                new HashMap<>(), scheduler, scheduler, offloaderStats, entryOffsetsCache);
    }

    private ReadHandle buildSmallLedger() throws Exception {
        LedgerHandle ledger = bk.createLedger(1, 1, 1, BookKeeper.DigestType.CRC32, "foobar".getBytes());
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        ledger.close();
        return bk.newOpenLedgerOp().withLedgerId(ledger.getId())
                .withPassword("foobar".getBytes()).withDigestType(DigestType.CRC32).execute().get();
    }

    @DataProvider
    public Object[][] errorDocuments() {
        return new Object[][] {
                {"EntityTooSmall", ENTITY_TOO_SMALL},
                {"InternalError", INTERNAL_ERROR},
        };
    }

    @Test(dataProvider = "errorDocuments")
    public void testOffloadFailsWhenCompleteMultipartUploadAnswers200WithAnErrorDocument(
            String errorCode, String errorDocument) throws Exception {
        completeMultipartUploadBody = errorDocument;
        requests.clear();
        @Cleanup
        BlobStoreManagedLedgerOffloader offloader = s3Offloader();
        @Cleanup
        ReadHandle readHandle = buildSmallLedger();
        UUID uuid = UUID.randomUUID();
        String dataObject = "/" + S3_BUCKET + "/" + DataBlockUtils.dataBlockOffloadKey(readHandle.getId(), uuid);
        String indexObject = "/" + S3_BUCKET + "/" + DataBlockUtils.indexBlockOffloadKey(readHandle.getId(), uuid);

        assertThatThrownBy(() -> offloader.offload(readHandle, uuid, new HashMap<>()).get(60, TimeUnit.SECONDS))
                .as("offload after CompleteMultipartUpload answered 200 OK with the %s document", errorCode)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IOException.class);

        assertThat(requests).as("the offloader completed the multipart upload")
                .contains("POST " + dataObject + "?uploadId=" + UPLOAD_ID);
        assertThat(requests).as("the offloader asked S3 for the metadata of the data object")
                .contains("HEAD " + dataObject);
        assertThat(requests).as("no index object for the data object that S3 did not create")
                .doesNotContain("PUT " + indexObject);
        assertThat(requests).as("the offloader aborted the multipart upload, so the part does not stay in the bucket")
                .contains("DELETE " + dataObject + "?uploadId=" + UPLOAD_ID);
    }
}

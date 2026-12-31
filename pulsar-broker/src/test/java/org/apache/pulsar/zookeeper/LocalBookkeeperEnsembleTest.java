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
package org.apache.pulsar.zookeeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.proto.BookieServer;
import org.apache.bookkeeper.stats.NullStatsProvider;
import org.apache.bookkeeper.stream.storage.conf.StorageConfiguration;
import org.apache.pulsar.common.util.PortManager;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LocalBookkeeperEnsembleTest {

    @BeforeMethod
    void setup() throws Exception {
    }

    @AfterMethod(alwaysRun = true)
    void teardown() throws Exception {
    }

    @Test
    public void testStartStop() throws Exception {

        final int numBk = 1;

        // Start local Bookies/ZooKeepers and confirm that they are running at specified ports
        LocalBookkeeperEnsemble ensemble = new LocalBookkeeperEnsemble(numBk, 0);
        ensemble.start();
        assertTrue(ensemble.getZkServer().isRunning());
        assertEquals(ensemble.getZkServer().getClientPort(), ensemble.getZookeeperPort());
        assertTrue(ensemble.getZkClient().getState().isConnected());
        assertTrue(ensemble.getBookies()[0].isRunning());

        // Stop local Bookies/ZooKeepers and confirm that they are correctly closed
        ensemble.stop();
        assertFalse(ensemble.getZkServer().isRunning());
        assertFalse(ensemble.getZkClient().getState().isConnected());
        assertFalse(ensemble.getBookies()[0].isRunning());
    }

    @Test(timeOut = 10_000)
    public void testStartWithSpecifiedStreamStoragePort() throws Exception {
        int port = PortManager.nextLockedFreePort();
        File rangeStoreDir;
        try {
            @Cleanup("stop")
            LocalBookkeeperEnsemble ensemble = new LocalBookkeeperEnsemble(1, 0, port, null, null, true, null);
            ensemble.startStandalone(new ServerConfiguration(), true);
            try (Socket socket = new Socket()) {
                assertThatCode(() -> socket.connect(new InetSocketAddress("127.0.0.1", port), 1000))
                        .as("Stream Storage should listen on port %d", port)
                        .doesNotThrowAnyException();
            }
            StorageConfiguration storage = new StorageConfiguration(ensemble.streamStorage.getConf().getServerConf());
            rangeStoreDir = storage.getRangeStoreDirs()[0];
            assertThat(rangeStoreDir).isDirectory();
        } finally {
            PortManager.releaseLockedPort(port);
        }
        assertThat(rangeStoreDir).as("Temporary range store after stopping the ensemble").doesNotExist();
    }

    /**
     * The range stores of the stream storage may still be deleting their files when the ensemble deletes its
     * temporary directories, which makes that delete fail. Stopping the ensemble must try again.
     */
    @Test
    public void testStopRetriesAFailedDirectoryDelete() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        LocalBookkeeperEnsemble ensemble = new LocalBookkeeperEnsemble(1, 0) {
            @Override
            void deleteDirectory(File directory) throws IOException {
                if (attempts.incrementAndGet() == 1) {
                    throw new DirectoryNotEmptyException(directory.getPath());
                }
                super.deleteDirectory(directory);
            }
        };
        File directory = Files.createTempDirectory("bk-ranges").toFile();
        ensemble.temporaryDirectories.add(directory);

        ensemble.stop();

        assertThat(directory).as("Temporary directory after a failed first delete").doesNotExist();
        assertThat(attempts).as("Delete attempts").hasValue(2);
    }

    /**
     * A bookie whose restart failed leaves both of its slots empty. Stopping the ensemble must skip that bookie
     * and still stop the others, instead of failing on the empty slot and leaving them running.
     */
    @Test(timeOut = 60_000)
    public void testStopAfterAFailedRestart() throws Exception {
        LocalBookkeeperEnsemble ensemble = new LocalBookkeeperEnsemble(2, 0);
        ensemble.start();
        BookieServer secondBookie = ensemble.getBookies()[1];
        assertTrue(secondBookie.isRunning());
        try {
            ensemble.stopBK(0);
            // Make the restart of bookie 0 fail before a bookie is built.
            ensemble.bsConfs[0].setStatsProviderClass(FailingStatsProvider.class);
            assertThrows(RuntimeException.class, () -> ensemble.startBK(0));

            ensemble.stopBK();
            assertFalse(secondBookie.isRunning());
        } finally {
            ensemble.stop();
        }
    }

    public static class FailingStatsProvider extends NullStatsProvider {
        public FailingStatsProvider() {
            throw new IllegalStateException("stats provider that cannot be created");
        }
    }
}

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
package org.apache.pulsar.broker.service.plugin;

import static org.apache.pulsar.broker.service.plugin.EntryFilterProvider.ENTRY_FILTER_DEFINITION_FILE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.testng.Assert;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class EntryFilterProviderTest {

    @Test
    public void testReadYamlFile() throws IOException {
        try (NarClassLoader cl = mock(NarClassLoader.class)) {
            when(cl.getServiceDefinition(ENTRY_FILTER_DEFINITION_FILE + ".yaml"))
                    .thenThrow(new NoSuchFileException(""));
            try {
                EntryFilterProvider.getEntryFilterDefinition(cl);
                Assert.fail();
            } catch (Exception e) {
                Assert.assertFalse(e instanceof NoSuchFileException);
            }
        }
        try (NarClassLoader cl = mock(NarClassLoader.class)) {
            when(cl.getServiceDefinition(ENTRY_FILTER_DEFINITION_FILE + ".yml"))
                    .thenThrow(new NoSuchFileException(""));
            try {
                EntryFilterProvider.getEntryFilterDefinition(cl);
                Assert.fail();
            } catch (Exception e) {
                Assert.assertFalse(e instanceof NoSuchFileException);
            }
        }
        try (NarClassLoader cl = mock(NarClassLoader.class)) {
            when(cl.getServiceDefinition(ENTRY_FILTER_DEFINITION_FILE + ".yaml"))
                    .thenThrow(new NoSuchFileException(""));
            when(cl.getServiceDefinition(ENTRY_FILTER_DEFINITION_FILE + ".yml"))
                    .thenThrow(new NoSuchFileException(""));
            try {
                EntryFilterProvider.getEntryFilterDefinition(cl);
                Assert.fail();
            } catch (Exception e) {
                Assert.assertTrue(e instanceof NoSuchFileException);
            }
        }
    }

    @Test
    public void testDuplicateEntryFilterNamesAreIgnoredOnLoad() throws Exception {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setEntryFiltersDirectory("/nonexistent-entry-filters-dir");
        AtomicInteger loadCount = new AtomicInteger();
        EntryFilterProvider provider = new EntryFilterProvider(conf) {
            @Override
            protected EntryFilter load(EntryFilterMetaData metadata) {
                loadCount.incrementAndGet();
                return mock(EntryFilter.class);
            }
        };
        provider.definitions = Map.of("test1", new EntryFilterMetaData(), "test2", new EntryFilterMetaData());

        // The same name twice passes validation, so loading it must not fail.
        provider.validateEntryFilters("test1,test1");
        List<EntryFilter> loaded = provider.loadEntryFiltersForPolicy(new EntryFilters("test1,test1"));
        Assert.assertEquals(loaded.size(), 1);
        Assert.assertEquals(loadCount.get(), 1);

        loadCount.set(0);
        loaded = provider.loadEntryFiltersForPolicy(new EntryFilters("test1,test2,test1"));
        Assert.assertEquals(loaded.size(), 2);
        Assert.assertEquals(loadCount.get(), 2);
    }

    private static EntryFilterProvider newProvider(ServiceConfiguration conf, CountDownLatch slowLoading,
                                                   CountDownLatch releaseSlow, CountDownLatch fastLoaded)
            throws IOException {
        final EntryFilterProvider provider = new EntryFilterProvider(conf) {
            @Override
            protected EntryFilter load(EntryFilterMetaData metadata) {
                final String name = metadata.getDefinition().getName();
                try {
                    if ("slow".equals(name)) {
                        slowLoading.countDown();
                        releaseSlow.await();
                    } else {
                        fastLoaded.countDown();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return mock(EntryFilter.class, name);
            }
        };
        final Map<String, EntryFilterMetaData> definitions = new HashMap<>();
        for (String name : List.of("slow", "fast")) {
            final EntryFilterMetaData metadata = new EntryFilterMetaData();
            metadata.setDefinition(new EntryFilterDefinition(name, null, EntryFilterTest.class.getName()));
            metadata.setArchivePath(Path.of(name));
            definitions.put(name, metadata);
        }
        provider.definitions = definitions;
        return provider;
    }

    @Test
    public void testConcurrentReloadsLeaveTheFiltersOfTheLatestConfiguration() throws Exception {
        final ServiceConfiguration conf = new ServiceConfiguration();
        final CountDownLatch slowLoading = new CountDownLatch(1);
        final CountDownLatch releaseSlow = new CountDownLatch(1);
        final CountDownLatch fastLoaded = new CountDownLatch(1);
        final EntryFilterProvider provider = newProvider(conf, slowLoading, releaseSlow, fastLoaded);

        // The first update starts loading its filter, which takes long.
        conf.setEntryFilterNames(List.of("slow"));
        final CompletableFuture<Void> first = CompletableFuture.runAsync(() -> {
            try {
                provider.reloadBrokerEntryFilters();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        Assert.assertTrue(slowLoading.await(10, TimeUnit.SECONDS));

        // The second update, which is the latest, arrives meanwhile.
        conf.setEntryFilterNames(List.of("fast"));
        final CompletableFuture<Void> second = CompletableFuture.runAsync(() -> {
            try {
                provider.reloadBrokerEntryFilters();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
        // The reloads are serialized, so the second one cannot load before the first one has finished.
        Assert.assertFalse(fastLoaded.await(500, TimeUnit.MILLISECONDS));

        releaseSlow.countDown();
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);

        Assert.assertEquals(provider.getBrokerEntryFilters().size(), 1);
        Assert.assertEquals(provider.getBrokerEntryFilters().get(0).toString(), "fast");
    }

    @Test
    public void testReloadReturnsTheReplacedFiltersWithoutClosingThem() throws Exception {
        final ServiceConfiguration conf = new ServiceConfiguration();
        final CountDownLatch released = new CountDownLatch(0);
        final EntryFilterProvider provider = newProvider(conf, released, released, released);
        conf.setEntryFilterNames(List.of("fast"));
        provider.reloadBrokerEntryFilters();
        final List<EntryFilter> loaded = provider.getBrokerEntryFilters();
        Assert.assertEquals(loaded.size(), 1);

        conf.setEntryFilterNames(List.of("slow"));
        final List<EntryFilter> replaced = provider.reloadBrokerEntryFilters();

        Assert.assertEquals(replaced, loaded);
        Assert.assertNotEquals(provider.getBrokerEntryFilters(), loaded);
        verify(loaded.get(0), never()).close();
        EntryFilterProvider.closeEntryFilters(replaced);
        verify(loaded.get(0)).close();
    }

    private static EntryFilterProvider newRecordingProvider(List<EntryFilter> loadedFilters) throws IOException {
        final EntryFilterProvider provider = new EntryFilterProvider(new ServiceConfiguration()) {
            @Override
            protected EntryFilter load(EntryFilterMetaData metadata) {
                final EntryFilter filter = mock(EntryFilter.class, metadata.getDefinition().getName());
                loadedFilters.add(filter);
                return filter;
            }
        };
        final EntryFilterMetaData metadata = new EntryFilterMetaData();
        metadata.setDefinition(new EntryFilterDefinition("f", null, EntryFilterTest.class.getName()));
        metadata.setArchivePath(Path.of("f"));
        provider.definitions = Map.of("f", metadata);
        return provider;
    }

    @Test
    public void testFiltersAlreadyLoadedAreClosedWhenALaterFilterIsNotFound() throws Exception {
        final List<EntryFilter> loadedFilters = new ArrayList<>();
        final EntryFilterProvider provider = newRecordingProvider(loadedFilters);

        Assert.assertThrows(RuntimeException.class,
                () -> provider.loadEntryFiltersForPolicy(new EntryFilters("f,missing")));

        Assert.assertEquals(loadedFilters.size(), 1);
        verify(loadedFilters.get(0)).close();
    }

    @Test
    public void testFiltersAlreadyLoadedAreClosedWhenALaterFilterFailsToLoad() throws Exception {
        final List<EntryFilter> loadedFilters = new ArrayList<>();
        final EntryFilterProvider provider = new EntryFilterProvider(new ServiceConfiguration()) {
            @Override
            protected EntryFilter load(EntryFilterMetaData metadata) throws IOException {
                if (loadedFilters.size() == 2) {
                    throw new IOException("cannot load");
                }
                final EntryFilter filter = mock(EntryFilter.class, metadata.getDefinition().getName());
                loadedFilters.add(filter);
                return filter;
            }
        };
        final EntryFilterMetaData metadata = new EntryFilterMetaData();
        metadata.setDefinition(new EntryFilterDefinition("f", null, EntryFilterTest.class.getName()));
        metadata.setArchivePath(Path.of("f"));
        provider.definitions = Map.of("f", metadata, "g", metadata, "h", metadata);

        Assert.assertThrows(IOException.class,
                () -> provider.loadEntryFiltersForPolicy(new EntryFilters("f,g,h")));

        Assert.assertEquals(loadedFilters.size(), 2);
        for (EntryFilter filter : loadedFilters) {
            verify(filter).close();
        }
    }
}

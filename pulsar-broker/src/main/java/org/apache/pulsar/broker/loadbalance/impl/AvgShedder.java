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
package org.apache.pulsar.broker.loadbalance.impl;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;
import com.google.common.hash.Hashing;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import lombok.CustomLog;
import org.apache.commons.lang3.mutable.MutableDouble;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.loadbalance.LoadSheddingStrategy;
import org.apache.pulsar.broker.loadbalance.ModularLoadManagerStrategy;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageMessageData;

@CustomLog
public class AvgShedder implements LoadSheddingStrategy, ModularLoadManagerStrategy {
    // Pending unloads produced by the current load-shedding attempt, keyed by stable bundle name.
    private final ConcurrentMap<String, PendingUnload> pendingBundleToUnload = new ConcurrentHashMap<>();
    // map broker to Scores. scores:0-100
    private final Map<String, Double> brokerScoreMap = new HashMap<>();
    // map broker hit count for high threshold/low threshold
    private final Map<String, MutableInt> brokerHitCountForHigh = new HashMap<>();
    private final Map<String, MutableInt> brokerHitCountForLow = new HashMap<>();
    private static final double MB = 1024 * 1024;
    // Each unload closes the topics of the bundle. Below this part of the traffic to offload, more unloads aren't
    // worth it.
    private static final double MIN_OFFLOAD_RATIO = 0.05;

    @Override
    public Multimap<String, String> findBundlesForUnloading(LoadData loadData, ServiceConfiguration conf) {
        // Start a fresh unload plan for this load-shedding attempt.
        pendingBundleToUnload.clear();
        // result returned by shedding, map broker to bundles.
        Multimap<String, String> selectedBundlesCache = ArrayListMultimap.create();

        // configuration for shedding.
        final double minThroughputThreshold = conf.getMinUnloadMessageThroughput();
        final double minMsgThreshold = conf.getMinUnloadMessage();
        final double maxUnloadPercentage = conf.getMaxUnloadPercentage();
        final double lowThreshold = conf.getLoadBalancerAvgShedderLowThreshold();
        final double highThreshold = conf.getLoadBalancerAvgShedderHighThreshold();
        final int hitCountHighThreshold = conf.getLoadBalancerAvgShedderHitCountHighThreshold();
        final int hitCountLowThreshold = conf.getLoadBalancerAvgShedderHitCountLowThreshold();
        final int maxUnloadBundleNum = conf.getMaxUnloadBundleNumPerShedding();
        log.debug().attr("highThreshold", highThreshold).attr("lowThreshold", lowThreshold)
                .attr("hitCountHighThreshold", hitCountHighThreshold)
                .attr("hitCountLowThreshold", hitCountLowThreshold).attr("minMsgThreshold", minMsgThreshold)
                .attr("minThroughputThreshold", minThroughputThreshold)
                .log("Shedding configuration");

        List<String> brokers = calculateScoresAndSort(loadData, conf);
        log.info().attr("brokers", brokers).log("sorted broker list");

        // find broker pairs for shedding.
        List<Pair<String, String>> pairs = findBrokerPairs(brokers, lowThreshold, highThreshold);
        log.info().attr("brokerHitCountForHigh", brokerHitCountForHigh)
                .attr("brokerHitCountForLow", brokerHitCountForLow)
                .log("Broker hit counts");
        if (pairs.isEmpty()) {
            log.debug("there is no any overload broker, no need to shedding bundles.");
            brokerHitCountForHigh.clear();
            brokerHitCountForLow.clear();
            return selectedBundlesCache;
        }

        // choosing bundles to unload.
        for (Pair<String, String> pair : pairs) {
            // Stop before the hit counts of the next pair are reset, so that the pair sheds in the next round.
            if (reachedUnloadBundleLimit(selectedBundlesCache, maxUnloadBundleNum)) {
                break;
            }
            String overloadedBroker = pair.getRight();
            String underloadedBroker = pair.getLeft();

            // check hit count for high threshold and low threshold.
            if (!(brokerHitCountForHigh.computeIfAbsent(underloadedBroker, __ -> new MutableInt(0))
                    .intValue() >= hitCountHighThreshold)
                    && !(brokerHitCountForHigh.computeIfAbsent(overloadedBroker, __ -> new MutableInt(0))
                    .intValue() >= hitCountHighThreshold)
                    && !(brokerHitCountForLow.computeIfAbsent(underloadedBroker, __ -> new MutableInt(0))
                    .intValue() >= hitCountLowThreshold)
                    && !(brokerHitCountForLow.computeIfAbsent(overloadedBroker, __ -> new MutableInt(0))
                    .intValue() >= hitCountLowThreshold)) {
                continue;
            }

            // if hit, remove entry.
            brokerHitCountForHigh.remove(underloadedBroker);
            brokerHitCountForHigh.remove(overloadedBroker);
            brokerHitCountForLow.remove(underloadedBroker);
            brokerHitCountForLow.remove(overloadedBroker);

            // select bundle for unloading.
            selectBundleForUnloading(loadData, overloadedBroker, underloadedBroker, minThroughputThreshold,
                    minMsgThreshold, maxUnloadPercentage, maxUnloadBundleNum, selectedBundlesCache);
        }
        return selectedBundlesCache;
    }

    private void selectBundleForUnloading(LoadData loadData, String overloadedBroker, String underloadedBroker,
                                          double minThroughputThreshold, double minMsgThreshold,
                                          double maxUnloadPercentage, int maxUnloadBundleNum,
                                          Multimap<String, String> selectedBundlesCache) {
        // calculate how much throughput to unload.
        LocalBrokerData minLocalBrokerData = loadData.getBrokerData().get(underloadedBroker).getLocalData();
        LocalBrokerData maxLocalBrokerData = loadData.getBrokerData().get(overloadedBroker).getLocalData();

        double minMsgRate = minLocalBrokerData.getMsgRateIn() + minLocalBrokerData.getMsgRateOut();
        double maxMsgRate = maxLocalBrokerData.getMsgRateIn() + maxLocalBrokerData.getMsgRateOut();

        double minThroughput = minLocalBrokerData.getMsgThroughputIn() + minLocalBrokerData.getMsgThroughputOut();
        double maxThroughput = maxLocalBrokerData.getMsgThroughputIn() + maxLocalBrokerData.getMsgThroughputOut();

        double msgRequiredFromUnloadedBundles = (maxMsgRate - minMsgRate) * maxUnloadPercentage;
        double throughputRequiredFromUnloadedBundles = (maxThroughput - minThroughput) * maxUnloadPercentage;

        boolean isMsgRateToOffload;
        MutableDouble trafficMarkedToOffload = new MutableDouble(0);

        if (msgRequiredFromUnloadedBundles > minMsgThreshold) {
            isMsgRateToOffload = true;
            trafficMarkedToOffload.setValue(msgRequiredFromUnloadedBundles);
        } else if (throughputRequiredFromUnloadedBundles > minThroughputThreshold) {
            isMsgRateToOffload = false;
            trafficMarkedToOffload.setValue(throughputRequiredFromUnloadedBundles);
        } else {
            log.infof(
                    "broker:[%s] is planning to shed bundles to broker:[%s],but the throughput %s MByte/s is "
                            + "less than minimumThroughputThreshold %s MByte/s, and the msgRate %s rate/s"
                            + " is also less than minimumMsgRateThreshold %s rate/s, skipping bundle unload.",
                    overloadedBroker, underloadedBroker, throughputRequiredFromUnloadedBundles / MB,
                    minThroughputThreshold / MB, msgRequiredFromUnloadedBundles, minMsgThreshold);
            return;
        }

        if (maxLocalBrokerData.getBundles().size() == 1) {
            log.warn().attr("bundle", maxLocalBrokerData.getBundles().iterator().next())
                    .attr("broker", overloadedBroker)
                    .log("HIGH USAGE WARNING: Sole namespace bundle is overloading broker. "
                            + "No Load Shedding will be done on this broker");
        } else if (maxLocalBrokerData.getBundles().isEmpty()) {
            log.warn().attr("broker", overloadedBroker).log("Broker is overloaded despite having no bundles");
        }

        // do shedding
        log.infof(
                "broker:[%s] is planning to shed bundles to broker:[%s]. "
                        + "maxBroker stat:scores:%s, throughput:%s, msgRate:%s. "
                        + "minBroker stat:scores:%s, throughput:%s, msgRate:%s. "
                        + "isMsgRateToOffload:%s,  trafficMarkedToOffload:%s",
                overloadedBroker, underloadedBroker, brokerScoreMap.get(overloadedBroker), maxThroughput,
                maxMsgRate, brokerScoreMap.get(underloadedBroker), minThroughput, minMsgRate,
                isMsgRateToOffload, trafficMarkedToOffload);

        Map<String, NamespaceBundleStats> ownerLastStats = maxLocalBrokerData.getLastStats();
        List<BundleTraffic> candidates = loadData.getBundleDataForLoadShedding().entrySet().stream().filter(e ->
                maxLocalBrokerData.getBundles().contains(e.getKey())
        ).filter(e ->
                !loadData.getRecentlyUnloadedBundles().containsKey(e.getKey())
        ).map((e) -> {
            NamespaceBundleStats latestStats = ownerLastStats != null ? ownerLastStats.get(e.getKey()) : null;
            return new BundleTraffic(e.getKey(),
                    getEffectiveBundleTraffic(e.getValue(), latestStats, isMsgRateToOffload),
                    getEffectiveBundleTraffic(e.getValue(), latestStats, false));
        }).sorted((e1, e2) ->
                Double.compare(e2.traffic(), e1.traffic())
        ).toList();

        final double minTrafficToOffload = trafficMarkedToOffload.doubleValue() * MIN_OFFLOAD_RATIO;
        // Bundles with large messages can carry the load of the broker although their message rate is low.
        final double minThroughputToOffload = throughputRequiredFromUnloadedBundles > minThroughputThreshold
                ? throughputRequiredFromUnloadedBundles * MIN_OFFLOAD_RATIO : Double.POSITIVE_INFINITY;
        double remainingTraffic = candidates.stream().mapToDouble(BundleTraffic::traffic).sum();
        double remainingThroughput = candidates.stream().mapToDouble(BundleTraffic::throughput).sum();
        for (BundleTraffic candidate : candidates) {
            if (reachedUnloadBundleLimit(selectedBundlesCache, maxUnloadBundleNum)) {
                break;
            }
            String bundle = candidate.bundle();
            double traffic = candidate.traffic();
            if (traffic > 0 && traffic <= trafficMarkedToOffload.doubleValue()) {
                boolean offloadNearlyDone = trafficMarkedToOffload.doubleValue() < minTrafficToOffload;
                boolean remainingBundlesTooSmall =
                        remainingTraffic < minTrafficToOffload && remainingThroughput < minThroughputToOffload;
                if (offloadNearlyDone || remainingBundlesTooSmall) {
                    log.debug().attr("broker", overloadedBroker)
                            .attr("isMsgRateToOffload", isMsgRateToOffload)
                            .attr("trafficMarkedToOffload", trafficMarkedToOffload)
                            .attr("remainingTraffic", remainingTraffic)
                            .attr("remainingThroughput", remainingThroughput)
                            .log("Unloading more bundles would offload too little traffic");
                    break;
                }
                selectedBundlesCache.put(overloadedBroker, bundle);
                pendingBundleToUnload.put(bundle, new PendingUnload(overloadedBroker, underloadedBroker));
                trafficMarkedToOffload.add(-traffic);
                log.debug().attr("bundle", bundle).attr("isMsgRateToOffload", isMsgRateToOffload)
                        .attr("traffic", traffic)
                        .log("Found bundle to unload");
            }
            remainingTraffic -= traffic;
            remainingThroughput -= candidate.throughput();
        }
    }

    private static boolean reachedUnloadBundleLimit(Multimap<String, String> selectedBundlesCache,
                                                    int maxUnloadBundleNum) {
        return maxUnloadBundleNum != -1 && selectedBundlesCache.size() >= maxUnloadBundleNum;
    }

    private static double getEffectiveBundleTraffic(BundleData bundleData, NamespaceBundleStats latestStats,
                                                    boolean isMsgRateToOffload) {
        TimeAverageMessageData shortTermData = bundleData != null ? bundleData.getShortTermData() : null;
        double shortTermTraffic = 0;
        if (shortTermData != null) {
            shortTermTraffic = isMsgRateToOffload
                    ? shortTermData.getMsgRateIn() + shortTermData.getMsgRateOut()
                    : shortTermData.getMsgThroughputIn() + shortTermData.getMsgThroughputOut();
        }
        double reportedTraffic = 0;
        if (latestStats != null) {
            reportedTraffic = isMsgRateToOffload
                    ? latestStats.msgRateIn + latestStats.msgRateOut
                    : latestStats.msgThroughputIn + latestStats.msgThroughputOut;
        }
        // Floor by the owner's latest reported load so lagging or stale short-term history
        // cannot cause AvgShedder to exceed its unload budget.
        return Math.max(shortTermTraffic, reportedTraffic);
    }

    @Override
    public void onActiveBrokersChange(Set<String> activeBrokers) {
        // Keep the original plan until the unload attempt completes. Selection can temporarily fall back when the
        // planned destination is unavailable.
    }

    @Override
    public void onUnloadAttemptCompleted() {
        pendingBundleToUnload.clear();
    }

    @VisibleForTesting
    boolean hasPendingDestination(String bundle) {
        return pendingBundleToUnload.containsKey(bundle);
    }

    private List<String> calculateScoresAndSort(LoadData loadData, ServiceConfiguration conf) {
        brokerScoreMap.clear();

        // calculate scores of brokers.
        for (Map.Entry<String, BrokerData> entry : loadData.getBrokerData().entrySet()) {
            LocalBrokerData localBrokerData = entry.getValue().getLocalData();
            String broker = entry.getKey();
            Double score = calculateScores(localBrokerData, conf);
            brokerScoreMap.put(broker, score);
            log.info().attr("broker", broker).attr("score", score)
                    .attr("throughput", localBrokerData.getMsgThroughputIn() + localBrokerData.getMsgThroughputOut())
                    .attr("messageRate", localBrokerData.getMsgRateIn() + localBrokerData.getMsgRateOut())
                    .log("Broker score");
        }

        // sort brokers by scores.
        return brokerScoreMap.entrySet().stream().sorted(Comparator.comparingDouble(Map.Entry::getValue))
                .map(Map.Entry::getKey).toList();
    }

    private Double calculateScores(LocalBrokerData localBrokerData, final ServiceConfiguration conf) {
        return localBrokerData.getMaxResourceUsageWithWeight(
                conf.getLoadBalancerCPUResourceWeight(),
                conf.getLoadBalancerDirectMemoryResourceWeight(),
                conf.getLoadBalancerBandwidthInResourceWeight(),
                conf.getLoadBalancerBandwidthOutResourceWeight()) * 100;
    }

    private List<Pair<String, String>> findBrokerPairs(List<String> brokers,
                                                       double lowThreshold, double highThreshold) {
        List<Pair<String, String>> pairs = new LinkedList<>();
        int i = 0, j = brokers.size() - 1;
        while (i <= j) {
            String maxBroker = brokers.get(j);
            String minBroker = brokers.get(i);
            if (brokerScoreMap.get(maxBroker) - brokerScoreMap.get(minBroker) < lowThreshold) {
                brokerHitCountForHigh.remove(maxBroker);
                brokerHitCountForHigh.remove(minBroker);

                brokerHitCountForLow.remove(maxBroker);
                brokerHitCountForLow.remove(minBroker);
            } else {
                pairs.add(Pair.of(minBroker, maxBroker));
                if (brokerScoreMap.get(maxBroker) - brokerScoreMap.get(minBroker) < highThreshold) {
                    brokerHitCountForLow.computeIfAbsent(minBroker, k -> new MutableInt(0)).increment();
                    brokerHitCountForLow.computeIfAbsent(maxBroker, k -> new MutableInt(0)).increment();

                    brokerHitCountForHigh.remove(maxBroker);
                    brokerHitCountForHigh.remove(minBroker);
                } else {
                    brokerHitCountForLow.computeIfAbsent(minBroker, k -> new MutableInt(0)).increment();
                    brokerHitCountForLow.computeIfAbsent(maxBroker, k -> new MutableInt(0)).increment();

                    brokerHitCountForHigh.computeIfAbsent(minBroker, k -> new MutableInt(0)).increment();
                    brokerHitCountForHigh.computeIfAbsent(maxBroker, k -> new MutableInt(0)).increment();
                }
            }
            i++;
            j--;
        }
        return pairs;
    }

    /**
     * This selector does not receive a stable bundle name and therefore cannot reuse a pending load-shedding
     * destination. Use {@link #selectBrokerForBundle(Set, String, BundleData, LoadData, ServiceConfiguration)} when
     * the bundle name is available.
     */
    @Override
    public Optional<String> selectBroker(Set<String> candidates, BundleData bundleToAssign, LoadData loadData,
                                         ServiceConfiguration conf) {
        return candidates.isEmpty() ? Optional.empty() : Optional.of(getExpectedBroker(candidates, bundleToAssign));
    }

    @Override
    public Optional<String> selectBrokerForBundle(Set<String> candidates, String bundle, BundleData bundleToAssign,
                                                   LoadData loadData, ServiceConfiguration conf) {
        return bundle == null
                ? selectBroker(candidates, bundleToAssign, loadData, conf)
                : selectBrokerWithBundleName(candidates, bundle, bundleToAssign, loadData, conf);
    }

    private Optional<String> selectBrokerWithBundleName(Set<String> candidates, String bundle,
                                                         BundleData bundleToAssign, LoadData loadData,
                                                         ServiceConfiguration conf) {
        final var pendingUnload = pendingBundleToUnload.get(bundle);
        if (pendingUnload == null) {
            return selectBroker(candidates, bundleToAssign, loadData, conf);
        }
        final String sourceBroker = pendingUnload.sourceBroker();
        final String pendingBroker = pendingUnload.destinationBroker();
        if (!candidates.contains(pendingBroker)) {
            log.debug().attr("broker", pendingBroker).attr("bundle", bundle).attr("candidates", candidates)
                    .log("Planned load-shedding destination is unavailable");
            Set<String> alternativeCandidates = new HashSet<>(candidates);
            alternativeCandidates.remove(sourceBroker);
            return selectBroker(alternativeCandidates, bundleToAssign, loadData, conf);
        }
        final double overloadThreshold = conf.getLoadBalancerBrokerOverloadedThresholdPercentage();
        final Optional<Double> pendingBrokerScore = getBrokerScore(pendingBroker, loadData, conf);
        if (pendingBrokerScore.isPresent() && pendingBrokerScore.get() > overloadThreshold) {
            Set<String> healthyCandidates = new HashSet<>();
            for (String candidate : candidates) {
                if (!candidate.equals(pendingBroker) && !candidate.equals(sourceBroker)
                        && getBrokerScore(candidate, loadData, conf)
                                .filter(score -> score <= overloadThreshold).isPresent()) {
                    healthyCandidates.add(candidate);
                }
            }
            if (!healthyCandidates.isEmpty()) {
                log.debug().attr("broker", pendingBroker).attr("bundle", bundle)
                        .attr("candidates", healthyCandidates)
                        .log("Planned load-shedding destination is overloaded; selecting a healthy alternative");
                return selectBroker(healthyCandidates, bundleToAssign, loadData, conf)
                        .or(() -> Optional.of(pendingBroker));
            }
        }
        return Optional.of(pendingBroker);
    }

    private Optional<Double> getBrokerScore(String broker, LoadData loadData, ServiceConfiguration conf) {
        BrokerData brokerData = loadData.getBrokerData().get(broker);
        return brokerData == null || brokerData.getLocalData() == null
                ? Optional.empty() : Optional.of(calculateScores(brokerData.getLocalData(), conf));
    }

    private static String getExpectedBroker(Collection<String> brokers, BundleData bundle) {
        List<String> sortedBrokers = new ArrayList<>(brokers);
        Collections.sort(sortedBrokers);

        try {
            // use random number as input of hashing function to avoid special case that,
            // if there is 4 brokers running in the cluster,and add broker5,and shutdown broker3,
            // then all bundles belonging to broker3 will be loaded on the same broker.
            final long hashcode = Hashing.crc32().hashString(String.valueOf(new Random().nextInt()),
                    StandardCharsets.UTF_8).padToLong();
            final int index = (int) (Math.abs(hashcode) % sortedBrokers.size());
            log.debug().attr("brokers", sortedBrokers).attr("bundle", bundle).attr("hashCode", hashcode)
                    .attr("index", index)
                    .log("Assignment details");
            return sortedBrokers.get(index);
        } catch (Throwable e) {
            // theoretically this logic branch should not be executed
            log.error().attr("bundle", bundle).exception(e).log("Bundle format is invalid");
            return sortedBrokers.get(Math.abs(bundle.hashCode()) % sortedBrokers.size());
        }
    }

    private record BundleTraffic(String bundle, double traffic, double throughput) {
    }

    private record PendingUnload(String sourceBroker, String destinationBroker) {
    }
}

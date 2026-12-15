// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
// This file is referenced from
// https://github.com/trinodb/trino/blob/master/core/trino-main/src/main/java/io/trino/execution/scheduler/UniformNodeSelector.java
// and modified by Doris

package org.apache.doris.datasource.scan;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.IndexedPriorityQueue;
import org.apache.doris.common.LoadException;
import org.apache.doris.common.ResettableRandomizedIterator;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.ConsistentHash;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.datasource.split.SplitWeight;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.resource.Tag;
import org.apache.doris.resource.computegroup.AllBackendComputeGroup;
import org.apache.doris.resource.computegroup.ComputeGroup;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.system.BeSelectionPolicy;
import org.apache.doris.system.SystemInfoService;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.hash.Funnel;
import com.google.common.hash.Hashing;
import com.google.common.hash.PrimitiveSink;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntUnaryOperator;
import java.util.stream.Collectors;

public class FederationBackendPolicy {
    private static final Logger LOG = LogManager.getLogger(FederationBackendPolicy.class);

    private static final long FIXED_SHUFFLE_SEED = 123456789L;

    protected final List<Backend> backends = Lists.newArrayList();
    private final Map<String, List<Backend>> backendMap = Maps.newHashMap();

    public Map<Backend, Long> getAssignedWeightPerBackend() {
        return assignedWeightPerBackend;
    }

    private Map<Backend, Long> assignedWeightPerBackend = Maps.newHashMap();
    private final NavigableMap<Long, Integer> assignedWeightCounts = new TreeMap<>();

    protected ConsistentHash<Split, Backend> consistentHash;

    private int nextBe = 0;
    private boolean initialized = false;

    private NodeSelectionStrategy nodeSelectionStrategy;
    private boolean enableSplitsRedistribution = true;
    private final int consistentHashSpreadNum;
    private final IntUnaryOperator randomIndex;

    // Create a ConsistentHash ring may be a time-consuming operation, so we cache it.
    private static LoadingCache<HashCacheKey, ConsistentHash<Split, Backend>> consistentHashCache;

    static {
        consistentHashCache = CacheBuilder.newBuilder().maximumSize(5)
                .build(new CacheLoader<HashCacheKey, ConsistentHash<Split, Backend>>() {
                    @Override
                    public ConsistentHash<Split, Backend> load(HashCacheKey key) {
                        return new ConsistentHash<>(Hashing.murmur3_128(), new SplitHash(),
                                new BackendHash(), key.bes, Config.split_assigner_virtual_node_number);
                    }
                });
    }

    private static class HashCacheKey {
        // sorted backend ids as key
        private List<String> beHashKeys;
        // backends is not part of key, just an attachment
        private List<Backend> bes;

        HashCacheKey(List<Backend> backends) {
            this.bes = backends;
            this.beHashKeys = backends.stream().map(b ->
                            String.format("id: %d, host: %s, port: %d", b.getId(), b.getHost(), b.getHeartbeatPort()))
                    .sorted()
                    .collect(Collectors.toList());
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof HashCacheKey)) {
                return false;
            }
            return Objects.equals(beHashKeys, ((HashCacheKey) obj).beHashKeys);
        }

        @Override
        public int hashCode() {
            return Objects.hash(beHashKeys);
        }

        @Override
        public String toString() {
            return "HashCache{" + "beHashKeys=" + beHashKeys + '}';
        }
    }

    public FederationBackendPolicy(NodeSelectionStrategy nodeSelectionStrategy) {
        this(nodeSelectionStrategy, 1);
    }

    public FederationBackendPolicy(NodeSelectionStrategy nodeSelectionStrategy, int consistentHashSpreadNum) {
        this(nodeSelectionStrategy, consistentHashSpreadNum, bound -> ThreadLocalRandom.current().nextInt(bound));
    }

    @VisibleForTesting
    FederationBackendPolicy(NodeSelectionStrategy nodeSelectionStrategy, int consistentHashSpreadNum,
            IntUnaryOperator randomIndex) {
        Preconditions.checkArgument(consistentHashSpreadNum >= 0, "consistentHashSpreadNum must be at least 0");
        this.nodeSelectionStrategy = nodeSelectionStrategy;
        this.consistentHashSpreadNum = consistentHashSpreadNum;
        this.randomIndex = randomIndex;
    }

    public FederationBackendPolicy() {
        this(NodeSelectionStrategy.ROUND_ROBIN);
    }

    public void init() throws UserException {
        if (!initialized) {
            init(Collections.emptyList());
            initialized = true;
        }
    }

    public void init(List<String> preLocations) throws UserException {
        ComputeGroup computeGroup = queryComputeGroup();
        init(computeGroup, preLocations.isEmpty() ? getQueryAvailableBackends(computeGroup)
                : queryBackendPolicy(preLocations).getCandidateBackends(computeGroup.getBackendList()));
    }

    public static List<Backend> getQueryAvailableBackends() throws UserException {
        return getQueryAvailableBackends(queryComputeGroup());
    }

    private static List<Backend> getQueryAvailableBackends(ComputeGroup computeGroup) {
        ConnectContext context = ConnectContext.get();
        StatementContext statement = context == null ? null : context.getStatementContext();
        ConnectorStatementScope scope = statement == null ? ConnectorStatementScope.NONE
                : statement.getOrCreateConnectorStatementScope();
        // The untagged root/admin group has no addressable ID, but is one stable selection domain.
        String groupId = computeGroup instanceof AllBackendComputeGroup
                ? AllBackendComputeGroup.class.getSimpleName() : computeGroup.getId();
        String key = "engine:external-scan-backends:" + computeGroup.getClass().getName() + ":" + groupId;
        // Selection can randomly fill a compute-node deficit with mixed nodes. Admission and every default
        // scan must reuse that result within the statement, while capability checks continue to read live state.
        return scope.computeIfAbsentForPlanning(key, () -> List.copyOf(queryBackendPolicy(Collections.emptyList())
                .getCandidateBackends(computeGroup.getBackendList())));
    }

    private static BeSelectionPolicy queryBackendPolicy(List<String> preLocations) {
        // scan node is used for query
        BeSelectionPolicy.Builder builder = new BeSelectionPolicy.Builder();
        builder.needQueryAvailable()
                .needLoadAvailable()
                .preferComputeNode(Config.prefer_compute_node_for_external_table)
                .assignExpectBeNum(Config.min_backend_num_for_external_table)
                .addPreLocations(preLocations);
        return builder.build();
    }

    public void init(BeSelectionPolicy policy) throws UserException {
        ComputeGroup computeGroup = queryComputeGroup();
        init(computeGroup, policy.getCandidateBackends(computeGroup.getBackendList()));
    }

    private void init(ComputeGroup computeGroup, List<Backend> candidates) throws UserException {
        backends.addAll(candidates);
        if (backends.isEmpty()) {
            if (Config.isCloudMode()) {
                throw new UserException("No available backends, "
                        + "in cloud maybe this cluster has been dropped, please `use @otherClusterName` switch it");
            } else {
                throw new UserException("No available backends for compute group: " + computeGroup.toString());
            }
        }
        // Statement admission shares candidate membership, but one-split scans must not all start on one BE.
        if (nodeSelectionStrategy == NodeSelectionStrategy.ROUND_ROBIN) {
            nextBe = randomIndex.applyAsInt(backends.size());
        }
        assignedWeightPerBackend.clear();
        assignedWeightCounts.clear();
        backendMap.clear();
        backendMap.putAll(backends.stream().collect(Collectors.groupingBy(Backend::getHost)));
        for (Backend backend : backends) {
            setAssignedWeight(backend, 0L);
        }

        try {
            consistentHash = consistentHashCache.get(new HashCacheKey(backends));
        } catch (ExecutionException e) {
            throw new UserException("failed to get consistent hash", e);
        }
    }

    private static ComputeGroup queryComputeGroup() throws UserException {
        ConnectContext ctx = ConnectContext.get();
        ComputeGroup computeGroup;
        if (ctx == null) {
            if (Config.isCloudMode()) {
                throw new AnalysisException("ConnectContext is null");
            }
            computeGroup = Env.getCurrentEnv().getComputeGroupMgr().getComputeGroupByName(Tag.VALUE_DEFAULT_TAG);
        } else {
            computeGroup = ctx.getComputeGroup();
        }
        if (Config.isNotCloudMode() && computeGroup.equals(ComputeGroup.INVALID_COMPUTE_GROUP)) {
            throw new LoadException(ComputeGroup.INVALID_COMPUTE_GROUP_ERR_MSG);
        }

        return computeGroup;
    }

    public Backend getNextBe() {
        Backend selectedBackend = backends.get(nextBe++);
        nextBe = nextBe % backends.size();
        return selectedBackend;
    }

    /**
     * Replace the round-robin order with a non-empty subset of the initialized candidates.
     * Load backend selection may intentionally retain only preferred candidates.
     */
    public void replaceBackendOrder(List<Backend> orderedBackends) {
        Preconditions.checkState(nodeSelectionStrategy == NodeSelectionStrategy.ROUND_ROBIN,
                "backend order can only be replaced for round-robin selection");
        Preconditions.checkArgument(!orderedBackends.isEmpty()
                        && new LinkedHashSet<>(orderedBackends).size() == orderedBackends.size()
                        && new LinkedHashSet<>(backends).containsAll(orderedBackends),
                "ordered backends must be a non-empty subset of the initialized candidates");
        backends.clear();
        backends.addAll(orderedBackends);
        backendMap.clear();
        backendMap.putAll(backends.stream().collect(Collectors.groupingBy(Backend::getHost)));
        nextBe = 0;
    }

    @VisibleForTesting
    public void setEnableSplitsRedistribution(boolean enableSplitsRedistribution) {
        this.enableSplitsRedistribution = enableSplitsRedistribution;
    }

    /**
     * Assign splits to each backend. Ensure that each backend receives a similar amount of data.
     * In order to make sure backends utilize the os page cache as much as possible, and all backends read splits
     * in the order of partitions(reading data in partition order can reduce the memory usage of backends),
     * splits should be sorted by path.
     * Fortunately, the process of obtaining splits ensures that the splits have been sorted according to the path.
     * If the splits are unordered, it is strongly recommended to sort them before calling this function.
     */
    public Multimap<Backend, Split> computeScanRangeAssignment(List<Split> splits) throws UserException {
        ListMultimap<Backend, Split> assignment = ArrayListMultimap.create();

        Collections.shuffle(splits, new Random(FIXED_SHUFFLE_SEED));
        if (backends.size() == 1 && splits.stream().allMatch(Split::isRemotelyAccessible)) {
            // Every remotely readable split has the same owner. Avoid per-split hashing,
            // candidate allocation and weight-map updates under the batch assignment lock.
            // Local-only splits still need the locality checks in the general path below.
            Backend backend = backends.get(0);
            boolean alternativesUsed = !isSpreadEnabled();
            long weight = 0;
            for (Split split : splits) {
                weight = Math.addExact(weight, split.getSplitWeight().getRawValue());
                if (alternativesUsed) {
                    split.setAlternativeHosts(Collections.emptyList());
                }
            }
            assignment.putAll(backend, splits);
            if (!splits.isEmpty()) {
                addAssignedWeight(backend, weight);
            }
            return assignment;
        }
        List<Split> remainingSplits;
        ResettableRandomizedIterator<Backend> randomCandidates = new ResettableRandomizedIterator<>(backends);

        // optimizedLocalScheduling enables prioritized assignment of splits to local nodes when splits contain
        // locality information
        if (Config.split_assigner_optimized_local_scheduling) {
            remainingSplits = new ArrayList<>(splits.size());
            for (Split split : splits) {
                if (split.isRemotelyAccessible() && (split.getHosts() != null && split.getHosts().length > 0)) {
                    List<Backend> candidateNodes = selectExactNodes(backendMap, split.getHosts());

                    Optional<Backend> chosenNode = candidateNodes.stream()
                            .min(Comparator.comparingLong(ownerNode -> assignedWeightPerBackend.get(ownerNode)));

                    // A host hint is a local preference for remotely readable splits. In spread mode, do not
                    // let a repeated hint monopolize one backend while other eligible backends are idle.
                    boolean localNodeIsWithinGlobalMinimum = chosenNode.isPresent();
                    if (localNodeIsWithinGlobalMinimum && isSpreadEnabled()) {
                        long minimumAssignedWeight = assignedWeightCounts.firstKey();
                        localNodeIsWithinGlobalMinimum = assignedWeightPerBackend.get(chosenNode.get())
                                <= minimumAssignedWeight;
                    }
                    if (localNodeIsWithinGlobalMinimum) {
                        Backend selectedBackend = chosenNode.get();
                        assignment.put(selectedBackend, split);
                        addAssignedWeight(selectedBackend, split.getSplitWeight().getRawValue());
                        continue;
                    }
                }
                remainingSplits.add(split);
            }
        } else {
            remainingSplits = splits;
        }

        for (Split split : remainingSplits) {
            List<Backend> candidateNodes;
            if (!split.isRemotelyAccessible()) {
                candidateNodes = selectExactNodes(backendMap, split.getHosts());
            } else {
                switch (nodeSelectionStrategy) {
                    case ROUND_ROBIN: {
                        Backend selectedBackend = backends.get(nextBe++);
                        nextBe = nextBe % backends.size();
                        candidateNodes = ImmutableList.of(selectedBackend);
                        break;
                    }
                    case RANDOM: {
                        randomCandidates.reset();
                        candidateNodes = consistentHashSpreadNum == 0 ? backends
                                : selectNodes(Config.split_assigner_min_random_candidate_num, randomCandidates);
                        break;
                    }
                    case CONSISTENT_HASHING: {
                        if (consistentHashSpreadNum == 0) {
                            candidateNodes = backends;
                        } else {
                            if (isSpreadEnabled()) {
                                int candidateCount = Math.min(consistentHashSpreadNum, backends.size());
                                candidateNodes = candidateCount >= backends.size() ? backends
                                        : consistentHash.getNode(split, candidateCount);
                            } else {
                                // The ring cannot find more candidates than eligible physical backends.
                                candidateNodes = consistentHash.getNode(split,
                                        Math.min(Config.split_assigner_min_consistent_hash_candidate_num,
                                                backends.size()));
                            }
                        }
                        break;
                    }
                    default: {
                        throw new RuntimeException();
                    }
                }
            }
            if (candidateNodes.isEmpty()) {
                if (LOG.isDebugEnabled()) {
                    LOG.debug("No nodes available to schedule {}. Available nodes {}", split,
                            backends);
                }
                throw new UserException(SystemInfoService.NO_SCAN_NODE_BACKEND_AVAILABLE_MSG);
            }

            Backend selectedBackend = isSpreadEnabled() && split.isRemotelyAccessible()
                    ? chooseNodeForSpread(candidateNodes) : chooseNodeForSplit(candidateNodes);
            // Alternative hosts are used only by global redistribution, which spread mode disables.
            if (!isSpreadEnabled()) {
                List<Backend> alternativeBackends = new ArrayList<>(candidateNodes);
                alternativeBackends.remove(selectedBackend);
                split.setAlternativeHosts(
                        alternativeBackends.stream().map(each -> each.getHost()).collect(Collectors.toList()));
            }
            assignment.put(selectedBackend, split);
            addAssignedWeight(selectedBackend, split.getSplitWeight().getRawValue());
        }

        // Global redistribution can move a split outside its hash candidates or its locality constraints.
        // The spread mode balances weights within each split's candidates during initial assignment instead.
        if (enableSplitsRedistribution && !isSpreadEnabled()) {
            equateDistribution(assignment);
        }
        return assignment;
    }

    /**
     * The method tries to make the distribution of splits more uniform. All nodes are arranged into a maxHeap and
     * a minHeap based on the number of splits that are assigned to them. Splits are redistributed, one at a time,
     * from a maxNode to a minNode until we have as uniform a distribution as possible.
     *
     * @param assignment the node-splits multimap after the first and the second stage
     */
    private void equateDistribution(ListMultimap<Backend, Split> assignment) {
        if (assignment.isEmpty()) {
            return;
        }

        // Small streaming batches usually keep the accumulated weights within the allowed variance.
        // Avoid rebuilding both priority queues when their first comparison would already stop redistribution.
        if (assignedWeightCounts.lastKey() - assignedWeightCounts.firstKey()
                <= SplitWeight.rawValueForStandardSplitCount(Config.split_assigner_max_split_num_variance)) {
            return;
        }

        List<Backend> allNodes = new ArrayList<>();
        allNodes.addAll(backends);
        Collections.sort(allNodes, Comparator.comparing(Backend::getId));

        if (allNodes.size() < 2) {
            return;
        }

        IndexedPriorityQueue<Backend> maxNodes = new IndexedPriorityQueue<>();
        for (Backend node : allNodes) {
            maxNodes.addOrUpdate(node, assignedWeightPerBackend.get(node));
        }

        IndexedPriorityQueue<Backend> minNodes = new IndexedPriorityQueue<>();
        for (Backend node : allNodes) {
            minNodes.addOrUpdate(node, Long.MAX_VALUE - assignedWeightPerBackend.get(node));
        }

        while (true) {
            if (maxNodes.isEmpty()) {
                return;
            }

            // fetch min and max node
            Backend maxNode = maxNodes.poll();
            Backend minNode = minNodes.poll();

            // Allow some degree of non uniformity when assigning splits to nodes. Usually data distribution
            // among nodes in a cluster won't be fully uniform (e.g. because hash function with non-uniform
            // distribution is used like consistent hashing). In such case it makes sense to assign splits to nodes
            // with data because of potential savings in network throughput and CPU time.
            if (assignedWeightPerBackend.get(maxNode) - assignedWeightPerBackend.get(minNode)
                    <= SplitWeight.rawValueForStandardSplitCount(Config.split_assigner_max_split_num_variance)) {
                return;
            }

            // move split from max to min
            Split redistributedSplit = redistributeSplit(assignment, maxNode, minNode);

            addAssignedWeight(maxNode, -redistributedSplit.getSplitWeight().getRawValue());
            addAssignedWeight(minNode, redistributedSplit.getSplitWeight().getRawValue());

            // add max back into maxNodes only if it still has assignments
            if (assignment.containsKey(maxNode)) {
                maxNodes.addOrUpdate(maxNode, assignedWeightPerBackend.get(maxNode));
            }

            // Add or update both the Priority Queues with the updated node priorities
            maxNodes.addOrUpdate(minNode, assignedWeightPerBackend.get(minNode));
            minNodes.addOrUpdate(minNode, Long.MAX_VALUE - assignedWeightPerBackend.get(minNode));
            minNodes.addOrUpdate(maxNode, Long.MAX_VALUE - assignedWeightPerBackend.get(maxNode));
        }
    }

    /**
     * The method selects and removes a split from the fromNode and assigns it to the toNode. There is an attempt to
     * redistribute a Non-local split if possible. This case is possible when there are multiple queries running
     * simultaneously. If a Non-local split cannot be found in the maxNode, next split is selected and reassigned.
     */
    @VisibleForTesting
    public static Split redistributeSplit(Multimap<Backend, Split> assignment, Backend fromNode,
            Backend toNode) {
        Iterator<Split> splitIterator = assignment.get(fromNode).iterator();
        Split splitToBeRedistributed = null;
        while (splitIterator.hasNext()) {
            Split split = splitIterator.next();
            // Try to select non-local split for redistribution
            if (split.getHosts() != null && !isSplitLocal(
                    split.getHosts(), fromNode.getHost())) {
                splitToBeRedistributed = split;
                break;
            }
        }
        // Select split if maxNode has no non-local splits in the current batch of assignment
        if (splitToBeRedistributed == null) {
            splitIterator = assignment.get(fromNode).iterator();
            while (splitIterator.hasNext()) {
                splitToBeRedistributed = splitIterator.next();
                // if toNode has split replication, transfer this split firstly
                if (splitToBeRedistributed.getHosts() != null && isSplitLocal(
                        splitToBeRedistributed.getHosts(), toNode.getHost())) {
                    break;
                }
                // if toNode is split alternative host, transfer this split firstly
                if (splitToBeRedistributed.getAlternativeHosts() != null && isSplitLocal(
                        splitToBeRedistributed.getAlternativeHosts(), toNode.getHost())) {
                    break;
                }
            }
        }
        splitIterator.remove();
        assignment.put(toNode, splitToBeRedistributed);
        return splitToBeRedistributed;
    }

    private static boolean isSplitLocal(String[] splitHosts, String host) {
        for (String splitHost : splitHosts) {
            if (splitHost.equals(host)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isSplitLocal(List<String> splitHosts, String host) {
        for (String splitHost : splitHosts) {
            if (splitHost.equals(host)) {
                return true;
            }
        }
        return false;
    }

    public static List<Backend> selectExactNodes(Map<String, List<Backend>> backendMap, String[] hosts) {
        Set<Backend> chosen = new LinkedHashSet<>();

        for (String host : hosts) {
            if (backendMap.containsKey(host)) {
                backendMap.get(host).stream()
                        .forEach(chosen::add);
            }
        }
        return ImmutableList.copyOf(chosen);
    }

    public static List<Backend> selectNodes(int limit, Iterator<Backend> candidates) {
        Preconditions.checkArgument(limit > 0, "limit must be at least 1");

        List<Backend> selected = new ArrayList<>(limit);
        while (selected.size() < limit && candidates.hasNext()) {
            selected.add(candidates.next());
        }

        return selected;
    }

    private Backend chooseNodeForSplit(List<Backend> candidateNodes) {
        Backend chosenNode = null;
        long minWeight = Long.MAX_VALUE;

        for (Backend node : candidateNodes) {
            long queuedWeight = assignedWeightPerBackend.get(node);
            if (queuedWeight <= minWeight) {
                chosenNode = node;
                minWeight = queuedWeight;
            }
        }

        return chosenNode;
    }

    private boolean isSpreadEnabled() {
        return (nodeSelectionStrategy == NodeSelectionStrategy.CONSISTENT_HASHING && consistentHashSpreadNum != 1)
                || (nodeSelectionStrategy == NodeSelectionStrategy.RANDOM && consistentHashSpreadNum == 0);
    }

    private void setAssignedWeight(Backend backend, long weight) {
        Long previousWeight = assignedWeightPerBackend.put(backend, weight);
        if (previousWeight != null) {
            decrementWeightCount(previousWeight);
        }
        assignedWeightCounts.merge(weight, 1, Integer::sum);
    }

    private void addAssignedWeight(Backend backend, long delta) {
        setAssignedWeight(backend, Math.addExact(assignedWeightPerBackend.get(backend), delta));
    }

    private void decrementWeightCount(long weight) {
        int count = assignedWeightCounts.get(weight);
        if (count == 1) {
            assignedWeightCounts.remove(weight);
        } else {
            assignedWeightCounts.put(weight, count - 1);
        }
    }

    private Backend chooseNodeForSpread(List<Backend> candidateNodes) {
        Backend chosenNode = null;
        long minWeight = Long.MAX_VALUE;
        int tiedNodes = 0;
        for (Backend node : candidateNodes) {
            long queuedWeight = assignedWeightPerBackend.get(node);
            if (queuedWeight < minWeight) {
                chosenNode = node;
                minWeight = queuedWeight;
                tiedNodes = 1;
            } else if (queuedWeight == minWeight && randomIndex.applyAsInt(++tiedNodes) == 0) {
                // Reservoir sampling gives every node with the minimum weight the same probability.
                chosenNode = node;
            }
        }
        return chosenNode;
    }

    public int numBackends() {
        return backends.size();
    }

    public Collection<Backend> getBackends() {
        return CollectionUtils.unmodifiableCollection(backends);
    }

    private static class BackendHash implements Funnel<Backend> {
        @Override
        public void funnel(Backend backend, PrimitiveSink primitiveSink) {
            primitiveSink.putLong(backend.getId());
        }
    }

    private static class SplitHash implements Funnel<Split> {
        @Override
        public void funnel(Split split, PrimitiveSink primitiveSink) {
            primitiveSink.putBytes(split.getSplitIdentity().getBytes(StandardCharsets.UTF_8));
            primitiveSink.putLong(split.getStart());
            primitiveSink.putLong(split.getLength());
        }
    }
}

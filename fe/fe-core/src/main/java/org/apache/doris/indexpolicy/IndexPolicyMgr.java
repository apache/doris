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

package org.apache.doris.indexpolicy;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.persist.gson.GsonPostProcessable;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.thrift.TSearchAnalyzer;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

public class IndexPolicyMgr implements Writable, GsonPostProcessable {
    private static final Logger LOG = LogManager.getLogger(IndexPolicyMgr.class);

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    @SerializedName(value = "idToIndexPolicy")
    private final Map<Long, IndexPolicy> idToIndexPolicy = Maps.newHashMap();
    // Keys are normalized to lowercase for case-insensitive lookup
    private final Map<String, IndexPolicy> nameToIndexPolicy = Maps.newHashMap();
    // Legacy metadata can contain case-distinct names that share a normalized key. Keep exact
    // bindings separately so a saved analyzer continues to resolve its original component.
    private final transient Map<String, IndexPolicy> exactNameToIndexPolicy = Maps.newHashMap();

    /**
     * Normalize policy name to lowercase for case-insensitive lookup.
     * Policy names are case-insensitive in Doris.
     */
    private static String normalizeKey(String name) {
        return name == null ? null : name.trim().toLowerCase(Locale.ROOT);
    }

    private static String exactKey(String name) {
        return name == null ? null : name.trim();
    }

    // Callers hold either the read or write lock. Prefer an exact legacy name binding and
    // retain normalized lookup only for interactive case-insensitive fallback.
    private IndexPolicy getPolicyByNameLocked(String name) {
        IndexPolicy exactPolicy = exactNameToIndexPolicy.get(exactKey(name));
        return exactPolicy != null ? exactPolicy : nameToIndexPolicy.get(normalizeKey(name));
    }

    // Callers hold either the read or write lock. BE dispatches a canonical built-in analyzer, then an
    // exact policy, then a built-in by normalized name; return a spelling that reaches that built-in,
    // or null for a policy.
    private String resolveTopLevelBuiltinLocked(String name, Set<String> builtins) {
        String exactName = exactKey(name);
        if (IndexPolicy.BUILTIN_ANALYZERS.contains(exactName) && builtins.contains(exactName)) {
            return exactName;
        }
        if (exactNameToIndexPolicy.containsKey(exactName)) {
            return null;
        }
        String normalizedName = normalizeKey(name);
        if (!builtins.contains(normalizedName)) {
            return null;
        }
        // BE checks an exact policy before the built-in normalizer, so the canonical spelling binds
        // that policy instead; only the spelling given here still reaches the built-in.
        if (!IndexPolicy.BUILTIN_ANALYZERS.contains(normalizedName)
                && exactNameToIndexPolicy.containsKey(normalizedName)) {
            return exactName;
        }
        return normalizedName;
    }

    /**
     * The spelling that makes an index's analyzer or normalizer name bind a built-in from
     * {@code builtins}, or null when {@link #getPolicyByName} gives its binding. Validation uses the
     * same order.
     */
    public String getTopLevelBuiltin(String name, Set<String> builtins) {
        readLock();
        try {
            return resolveTopLevelBuiltinLocked(name, builtins);
        } finally {
            readUnlock();
        }
    }

    private void writeLock() {
        lock.writeLock().lock();
    }

    private void writeUnlock() {
        lock.writeLock().unlock();
    }

    private void readLock() {
        lock.readLock().lock();
    }

    private void readUnlock() {
        lock.readLock().unlock();
    }

    // Keep exact bindings and use the highest policy ID for normalized-name fallback.
    // Callers hold the write lock.
    private void registerPolicyNameLocked(IndexPolicy indexPolicy) {
        String exactName = exactKey(indexPolicy.getName());
        IndexPolicy exactCurrent = exactNameToIndexPolicy.get(exactName);
        if (exactCurrent == null || indexPolicy.getId() > exactCurrent.getId()) {
            exactNameToIndexPolicy.put(exactName, indexPolicy);
        }

        String normalizedName = normalizeKey(indexPolicy.getName());
        IndexPolicy current = nameToIndexPolicy.get(normalizedName);
        if (current == null || indexPolicy.getId() > current.getId()) {
            nameToIndexPolicy.put(normalizedName, indexPolicy);
        }
        if (current != null && current.getId() != indexPolicy.getId()) {
            LOG.warn("Index policies '{}' (id={}) and '{}' (id={}) have the same normalized name; "
                            + "using the policy with the higher ID for name lookup",
                    current.getName(), current.getId(), indexPolicy.getName(), indexPolicy.getId());
        }
    }

    private void unregisterPolicyNameLocked(IndexPolicy indexPolicy) {
        String exactName = exactKey(indexPolicy.getName());
        String normalizedName = normalizeKey(indexPolicy.getName());
        IndexPolicy exactCurrent = exactNameToIndexPolicy.get(exactName);
        IndexPolicy current = nameToIndexPolicy.get(normalizedName);
        if (exactCurrent != null && exactCurrent.getId() == indexPolicy.getId()) {
            exactNameToIndexPolicy.remove(exactName);
        }
        if (current != null && current.getId() == indexPolicy.getId()) {
            nameToIndexPolicy.remove(normalizedName);
        }
        for (IndexPolicy remaining : idToIndexPolicy.values()) {
            if (exactName.equals(exactKey(remaining.getName()))
                    || normalizedName.equals(normalizeKey(remaining.getName()))) {
                registerPolicyNameLocked(remaining);
            }
        }
    }

    public List<IndexPolicy> getCopiedIndexPolicies() {
        List<IndexPolicy> copiedPolicies = Lists.newArrayList();
        readLock();
        try {
            // Send every legacy policy to BE so exact bindings survive normalized-name collisions.
            copiedPolicies.addAll(idToIndexPolicy.values());
        } finally {
            readUnlock();
        }
        return copiedPolicies;
    }

    public void validateAnalyzerExists(String analyzerName) throws DdlException {
        readLock();
        try {
            if (resolveTopLevelBuiltinLocked(analyzerName, IndexPolicy.BUILTIN_ANALYZERS) != null) {
                return;
            }
            IndexPolicy policy = getPolicyByNameLocked(analyzerName);
            if (policy == null) {
                throw new DdlException("Analyzer '" + analyzerName + "' does not exist");
            }
            if (policy.getType() != IndexPolicyTypeEnum.ANALYZER) {
                throw new DdlException("Policy '" + analyzerName + "' is not an analyzer");
            }
            if (policy.isInvalid()) {
                throw new DdlException("Analyzer '" + analyzerName + "' is invalid");
            }
            validateReferencedComponentsUsableLocked(analyzerName, policy);
        } finally {
            readUnlock();
        }
    }

    /** Pin a query-only analyzer and all its references to the same catalog snapshot. */
    public TSearchAnalyzer bindSearchAnalyzer(String name) throws DdlException {
        readLock();
        try {
            String builtin = resolveTopLevelBuiltinLocked(name, IndexPolicy.BUILTIN_ANALYZERS);
            if (builtin != null) {
                if ("none".equals(builtin)) {
                    throw new DdlException("search_analyzer must tokenize text, 'none' is not supported");
                }
                return new TSearchAnalyzer().setName(builtin);
            }
            validateAnalyzerExists(name);
            IndexPolicy analyzer = getPolicyByNameLocked(name);
            if (resolveGramTokenizerMode(name).isPresent()) {
                throw new DdlException("Gram analyzer '" + name + "' cannot be used as search_analyzer");
            }
            Map<String, Long> components = new TreeMap<>();
            Map<String, String> props = analyzer.getProperties();
            bindComponents(props.get(IndexPolicy.PROP_TOKENIZER), IndexPolicyTypeEnum.TOKENIZER, components);
            bindComponents(props.get(IndexPolicy.PROP_CHAR_FILTER), IndexPolicyTypeEnum.CHAR_FILTER, components);
            bindComponents(props.get(IndexPolicy.PROP_TOKEN_FILTER), IndexPolicyTypeEnum.TOKEN_FILTER, components);
            return new TSearchAnalyzer().setName(analyzer.getName()).setPolicyId(analyzer.getId())
                    .setComponentIds(components);
        } finally {
            readUnlock();
        }
    }

    private void bindComponents(String names, IndexPolicyTypeEnum type, Map<String, Long> components)
            throws DdlException {
        if (names == null || names.isEmpty()) {
            return;
        }
        for (String reference : names.split(",")) {
            String name = reference.trim();
            // CREATE accepts a trailing comma and BE skips the empty name after it.
            if (name.isEmpty()) {
                continue;
            }
            validatePolicyReference(name, type);
            IndexPolicy policy = getPolicyByNameLocked(name);
            components.put(name, policy == null ? 0L : policy.getId());
        }
    }

    /**
     * Older metadata may retain components that current validation rejects. Load these policies so
     * one obsolete policy cannot prevent FE startup, but reject analyzers that reference them before
     * BE tries to construct the analyzer during index construction or querying.
     */
    private void validateReferencedComponentsUsableLocked(String analyzerName, IndexPolicy analyzer)
            throws DdlException {
        Map<String, String> analyzerProperties = analyzer.getProperties();
        if (analyzerProperties == null) {
            return;
        }
        String tokenizerName = analyzerProperties.get(IndexPolicy.PROP_TOKENIZER);
        IndexPolicy tokenizer = tokenizerName == null
                ? null : getPolicyByNameLocked(tokenizerName);
        if (tokenizer != null && tokenizer.getType() != IndexPolicyTypeEnum.TOKENIZER) {
            throw new DdlException("Referenced policy '" + tokenizerName + "' is of type "
                    + tokenizer.getType() + " but expected " + IndexPolicyTypeEnum.TOKENIZER);
        }
        if (tokenizer != null && tokenizer.isInvalid()) {
            throw new DdlException("Analyzer '" + analyzerName + "' references invalid tokenizer '"
                    + tokenizerName + "'");
        }

        String tokenFilterNames = analyzerProperties.get(IndexPolicy.PROP_TOKEN_FILTER);
        if (tokenFilterNames != null && !tokenFilterNames.isEmpty()) {
            for (String tokenFilterName : tokenFilterNames.split(",\\s*")) {
                IndexPolicy tokenFilter = getPolicyByNameLocked(tokenFilterName);
                if (tokenFilter != null && tokenFilter.getType() != IndexPolicyTypeEnum.TOKEN_FILTER) {
                    throw new DdlException("Referenced policy '" + tokenFilterName + "' is of type "
                            + tokenFilter.getType() + " but expected " + IndexPolicyTypeEnum.TOKEN_FILTER);
                }
                if (tokenFilter != null && tokenFilter.isInvalid()) {
                    throw new DdlException("Analyzer '" + analyzerName + "' references token filter '"
                            + tokenFilterName + "' of type '"
                            + tokenFilter.getProperties().get(IndexPolicy.PROP_TYPE)
                            + "', which is no longer supported");
                }
            }
        }

        validateReferencedFilterTypesLocked(analyzerProperties.get(IndexPolicy.PROP_CHAR_FILTER),
                IndexPolicyTypeEnum.CHAR_FILTER);
    }

    private void validateReferencedFilterTypesLocked(String filterNames, IndexPolicyTypeEnum expectedType)
            throws DdlException {
        if (filterNames == null || filterNames.isEmpty()) {
            return;
        }
        for (String filterName : filterNames.split(",\\s*")) {
            IndexPolicy filter = getPolicyByNameLocked(filterName);
            if (filter != null && filter.getType() != expectedType) {
                throw new DdlException("Referenced policy '" + filterName + "' is of type "
                        + filter.getType() + " but expected " + expectedType);
            }
            if (filter != null && filter.isInvalid()) {
                throw new DdlException("Referenced " + expectedType + " policy '" + filterName
                        + "' is invalid");
            }
        }
    }

    /**
     * Decides whether {@code analyzerName} is a "gram family" analyzer: an ngram tokenizer that
     * explicitly carries mode (sparse/auto/dense). On the BE side a gram-family analyzer produces
     * only sparse/dense gram postings, which only the SNII storage format can read and which carry
     * no positions (no phrase queries); the caller (currently
     * {@code InvertedIndexUtil.checkAnalyzerName}) uses this to constrain the index properties.
     *
     * <p>Returns {@code Optional.empty()} when this is not a custom analyzer (null, a built-in
     * analyzer name, not found, wrong type), when the tokenizer is not ngram, or when the ngram
     * carries no mode (the legacy min_gram/max_gram usage). On a hit it returns the lower-cased mode
     * value.
     */
    public Optional<String> resolveGramTokenizerMode(String analyzerName) {
        if (analyzerName == null) {
            return Optional.empty();
        }
        String normalizedName = normalizeKey(analyzerName);
        if (IndexPolicy.BUILTIN_ANALYZERS.contains(normalizedName)) {
            return Optional.empty();
        }

        readLock();
        try {
            IndexPolicy analyzer = nameToIndexPolicy.get(normalizedName);
            if (analyzer == null || analyzer.getType() != IndexPolicyTypeEnum.ANALYZER) {
                return Optional.empty();
            }
            String tokenizerRef = analyzer.getProperties().get(IndexPolicy.PROP_TOKENIZER);
            ResolvedAnalyzerComponent tokenizer;
            try {
                tokenizer = resolveAnalyzerComponentLocked(tokenizerRef, IndexPolicyTypeEnum.TOKENIZER);
            } catch (DdlException e) {
                // A dangling tokenizer reference (dropped, say) is not this method's problem to
                // report; other validation paths handle it.
                return Optional.empty();
            }
            if (!"ngram".equals(tokenizer.componentType)) {
                return Optional.empty();
            }
            String mode = tokenizer.properties.get("mode");
            return (mode == null || mode.isEmpty()) ? Optional.empty() : Optional.of(mode.toLowerCase());
        } finally {
            readUnlock();
        }
    }

    public void validateNormalizerExists(String normalizerName) throws DdlException {
        readLock();
        try {
            if (resolveTopLevelBuiltinLocked(normalizerName, IndexPolicy.BUILTIN_NORMALIZERS) != null) {
                return;
            }
            IndexPolicy policy = getPolicyByNameLocked(normalizerName);
            if (policy == null) {
                throw new DdlException("Normalizer '" + normalizerName + "' does not exist");
            }
            if (policy.getType() != IndexPolicyTypeEnum.NORMALIZER) {
                throw new DdlException("Policy '" + normalizerName + "' is not a normalizer");
            }
            // BE merges the normalizer property into the analyzer name and builds a built-in analyzer
            // for these names before it looks up any policy, so such a binding never runs the policy.
            if (IndexPolicy.BUILTIN_ANALYZERS.contains(policy.getName())) {
                throw new DdlException("Normalizer '" + normalizerName + "' binds policy '" + policy.getName()
                        + "', whose name is a built-in analyzer name and is therefore never used;"
                        + " rename the policy or use the built-in analyzer instead");
            }
            if (policy.isInvalid()) {
                throw new DdlException("Normalizer '" + normalizerName + "' is invalid");
            }
            Map<String, String> properties = policy.getProperties();
            if (properties != null) {
                validateReferencedFilterTypesLocked(properties.get(IndexPolicy.PROP_TOKEN_FILTER),
                        IndexPolicyTypeEnum.TOKEN_FILTER);
                validateReferencedFilterTypesLocked(properties.get(IndexPolicy.PROP_CHAR_FILTER),
                        IndexPolicyTypeEnum.CHAR_FILTER);
            }
        } finally {
            readUnlock();
        }
    }

    public void createIndexPolicy(boolean ifNotExists, String policyName,
            IndexPolicyTypeEnum type, Map<String, String> properties) throws UserException {
        if (policyName == null || policyName.trim().isEmpty()) {
            throw new DdlException("Policy name cannot be empty or null");
        }
        // Normalize policy name for case-insensitive comparison with built-in names
        String normalizedName = normalizeKey(policyName);
        writeLock();
        try {
            if (ifNotExists && nameToIndexPolicy.containsKey(normalizedName)) {
                return;
            }
            if (IndexPolicy.BUILTIN_TOKENIZERS.contains(normalizedName)) {
                throw new DdlException("Policy name '" + policyName + "' conflicts with built-in tokenizer name");
            }
            if (IndexPolicy.BUILTIN_TOKEN_FILTERS.contains(normalizedName)) {
                throw new DdlException("Policy name '" + policyName + "' conflicts with built-in token filter name");
            }
            if (IndexPolicy.BUILTIN_CHAR_FILTERS.contains(normalizedName)) {
                throw new DdlException("Policy name '" + policyName + "' conflicts with built-in char filter name");
            }
            if (IndexPolicy.BUILTIN_ANALYZERS.contains(normalizedName)) {
                throw new DdlException("Policy name '" + policyName + "' conflicts with built-in analyzer name");
            }

            Map<String, String> storedProperties = properties == null
                    ? null : Maps.newHashMap(properties);
            validatePolicyProperties(type, storedProperties);
            if (type == IndexPolicyTypeEnum.TOKENIZER
                    && "ngram".equals(storedProperties.get(IndexPolicy.PROP_TYPE))) {
                // Presence distinguishes policies created with the absolute-size limit from
                // compatible policies replayed from a version before max_ngram_diff existed.
                storedProperties.putIfAbsent("max_ngram_diff", "1");
            }
            IndexPolicy indexPolicy = IndexPolicy.create(policyName, type, storedProperties);

            if (nameToIndexPolicy.containsKey(normalizedName)) {
                if (ifNotExists) {
                    return;
                }
                throw new DdlException("Index policy " + policyName + " already exists");
            }

            idToIndexPolicy.put(indexPolicy.getId(), indexPolicy);
            registerPolicyNameLocked(indexPolicy);
            Env.getCurrentEnv().getEditLog().logCreateIndexPolicy(indexPolicy);
        } finally {
            writeUnlock();
        }
        LOG.info("Created index policy successfully: {}", policyName);
    }

    public IndexPolicy getPolicyByName(String name) {
        readLock();
        try {
            return getPolicyByNameLocked(name);
        } finally {
            readUnlock();
        }
    }

    private void validatePolicyProperties(IndexPolicyTypeEnum type, Map<String, String> properties)
            throws DdlException {
        if (properties == null) {
            throw new DdlException("Properties cannot be null");
        }

        switch (type) {
            case ANALYZER:
                validateAnalyzerProperties(properties);
                break;
            case TOKENIZER:
                validateTokenizerProperties(properties);
                break;
            case TOKEN_FILTER:
                validateTokenFilterProperties(properties);
                break;
            case CHAR_FILTER:
                validateCharFilterProperties(properties);
                break;
            case NORMALIZER:
                validateNormalizerProperties(properties);
                break;
            default:
                throw new DdlException("Unknown index policy type: " + type);
        }
    }

    private void validateAnalyzerProperties(Map<String, String> properties) throws DdlException {
        for (String key : properties.keySet()) {
            if (!key.equals(IndexPolicy.PROP_TOKENIZER)
                    && !key.equals(IndexPolicy.PROP_TOKEN_FILTER)
                    && !key.equals(IndexPolicy.PROP_CHAR_FILTER)) {
                throw new DdlException("Invalid analyzer property: '" + key + "'. Only '"
                    + IndexPolicy.PROP_TOKENIZER + "' and '" + IndexPolicy.PROP_TOKEN_FILTER
                        + "' and '" + IndexPolicy.PROP_CHAR_FILTER + "' are allowed.");
            }
        }

        String tokenizer = properties.get(IndexPolicy.PROP_TOKENIZER);
        if (tokenizer == null || tokenizer.isEmpty()) {
            throw new DdlException("ANALYZER must specify a 'tokenizer' property");
        }
        validatePolicyReference(tokenizer, IndexPolicyTypeEnum.TOKENIZER);

        String tokenFilters = properties.get(IndexPolicy.PROP_TOKEN_FILTER);
        if (tokenFilters != null && !tokenFilters.isEmpty()) {
            for (String filter : tokenFilters.split(",\\s*")) {
                validatePolicyReference(filter, IndexPolicyTypeEnum.TOKEN_FILTER);
            }
        }

        String charFilters = properties.get(IndexPolicy.PROP_CHAR_FILTER);
        if (charFilters != null && !charFilters.isEmpty()) {
            for (String filter : charFilters.split(",\\s*")) {
                validatePolicyReference(filter, IndexPolicyTypeEnum.CHAR_FILTER);
            }
        }
        validateGramFamilyAnalyzerLocked(properties);
    }

    // Gram-family constraint: when the tokenizer is ngram and carries mode (sparse/auto/dense
    // -- any value, dense included), the analyzer may not stack any char filter or token
    // filter on top -- the gram split boundaries must be drawn entirely by the tokenizer itself
    // (case folding and the like go through the tokenizer's own lower_case property and happen
    // before the split), otherwise a stacked filter would transform the text or the terms
    // around the gram boundaries and break the reproducible semantics of a sparse/dense gram
    // index.
    //
    // This mirrors BE exactly. CustomAnalyzerProvider only derives a gram scheme when
    // `char_filter_configs` and `token_filter_configs` are both empty, so an analyzer that FE
    // let through with a char filter would be constrained here like a gram index (SNII
    // required, support_phrase forced to false) while BE built one that can never accelerate
    // LIKE/REGEXP -- silently degraded, with no error anywhere.
    private void validateGramFamilyAnalyzerLocked(Map<String, String> properties) throws DdlException {
        ResolvedAnalyzerComponent tokenizer = resolveAnalyzerComponentLocked(
                properties.get(IndexPolicy.PROP_TOKENIZER), IndexPolicyTypeEnum.TOKENIZER);
        if (!"ngram".equals(tokenizer.componentType)) {
            return;
        }
        String gramMode = tokenizer.properties.get("mode");
        if (gramMode == null || gramMode.isEmpty()) {
            return;
        }
        String charFilterNames = properties.get(IndexPolicy.PROP_CHAR_FILTER);
        if (charFilterNames != null && !charFilterNames.isEmpty()) {
            throw new DdlException("char filter '" + charFilterNames
                    + "' cannot be combined with ngram tokenizer mode=" + gramMode.toLowerCase()
                    + " (gram-family analyzers must be tokenizer-only)");
        }
        String tokenFilterNames = properties.get(IndexPolicy.PROP_TOKEN_FILTER);
        if (tokenFilterNames == null || tokenFilterNames.isEmpty()) {
            return;
        }
        // Any token filter in the chain is rejected; if one of them is lowercase, prefer that
        // more specific hint (even when it is not the first), because "use the tokenizer's own
        // lower_case" is the only correct fix for that spelling.
        String[] tokenFilters = tokenFilterNames.split(",\\s*");
        for (String tokenFilterName : tokenFilters) {
            ResolvedAnalyzerComponent tokenFilter = resolveAnalyzerComponentLocked(
                    tokenFilterName, IndexPolicyTypeEnum.TOKEN_FILTER);
            if ("lowercase".equals(tokenFilter.componentType)) {
                throw new DdlException("lowercase token filter cannot be combined with ngram tokenizer mode="
                        + gramMode.toLowerCase()
                        + "; use the tokenizer's own lower_case=true "
                        + "(folding must happen before gram boundaries)");
            }
        }
        throw new DdlException("token filter '" + tokenFilters[0]
                + "' cannot be combined with ngram tokenizer mode=" + gramMode.toLowerCase()
                + " (gram-family analyzers must be tokenizer-only)");
    }

    private ResolvedAnalyzerComponent resolveAnalyzerComponentLocked(String referenceName,
            IndexPolicyTypeEnum expectedType) throws DdlException {
        String normalizedName = normalizeKey(referenceName);
        boolean builtin = expectedType == IndexPolicyTypeEnum.TOKENIZER
                ? IndexPolicy.BUILTIN_TOKENIZERS.contains(normalizedName)
                : IndexPolicy.BUILTIN_TOKEN_FILTERS.contains(normalizedName);
        if (builtin) {
            return new ResolvedAnalyzerComponent(referenceName, normalizedName,
                    Map.of(IndexPolicy.PROP_TYPE, normalizedName));
        }

        IndexPolicy policy = nameToIndexPolicy.get(normalizedName);
        if (policy == null) {
            throw new DdlException("Referenced " + expectedType + " policy '"
                    + referenceName + "' does not exist");
        }
        if (policy.getType() != expectedType) {
            throw new DdlException("Referenced policy '" + referenceName + "' is of type "
                    + policy.getType() + " but expected " + expectedType);
        }
        return new ResolvedAnalyzerComponent(referenceName,
                policy.getProperties().get(IndexPolicy.PROP_TYPE),
                policy.getProperties());
    }

    private static final class ResolvedAnalyzerComponent {
        private final String referenceName;
        private final String componentType;
        private final Map<String, String> properties;

        private ResolvedAnalyzerComponent(String referenceName, String componentType,
                Map<String, String> properties) {
            this.referenceName = referenceName;
            this.componentType = componentType;
            this.properties = properties;
        }
    }

    private void validateNormalizerProperties(Map<String, String> properties) throws DdlException {
        if (properties.containsKey(IndexPolicy.PROP_TOKENIZER)) {
            throw new DdlException("Normalizer cannot contain 'tokenizer' field");
        }

        String charFilters = properties.get(IndexPolicy.PROP_CHAR_FILTER);
        String tokenFilters = properties.get(IndexPolicy.PROP_TOKEN_FILTER);

        if ((charFilters == null || charFilters.isEmpty())
                && (tokenFilters == null || tokenFilters.isEmpty())) {
            throw new DdlException("Normalizer must contain at least one 'char_filter' or 'token_filter'");
        }

        if (charFilters != null && !charFilters.isEmpty()) {
            for (String filter : charFilters.split(",\\s*")) {
                validatePolicyReference(filter, IndexPolicyTypeEnum.CHAR_FILTER);
            }
        }

        if (tokenFilters != null && !tokenFilters.isEmpty()) {
            for (String filter : tokenFilters.split(",\\s*")) {
                validatePolicyReference(filter, IndexPolicyTypeEnum.TOKEN_FILTER);
            }
        }

        for (String key : properties.keySet()) {
            if (!key.equals(IndexPolicy.PROP_CHAR_FILTER)
                    && !key.equals(IndexPolicy.PROP_TOKEN_FILTER)) {
                throw new DdlException("Invalid normalizer property: '" + key + "'. Only '"
                        + IndexPolicy.PROP_CHAR_FILTER + "' and '" + IndexPolicy.PROP_TOKEN_FILTER
                        + "' are allowed.");
            }
        }
    }

    private void validatePolicyReference(String name, IndexPolicyTypeEnum expectedType)
            throws DdlException {
        String normalizedName = normalizeKey(name);
        IndexPolicy policy = getPolicyByName(name);
        if (policy != null) {
            if (policy.getType() != expectedType) {
                throw new DdlException("Referenced policy '" + name + "' is of type "
                        + policy.getType() + " but expected " + expectedType);
            }
            if (policy.isInvalid()) {
                throw new DdlException("Referenced " + expectedType + " policy '" + name + "' is invalid");
            }
            return;
        }
        if (expectedType == IndexPolicyTypeEnum.TOKENIZER
                && IndexPolicy.BUILTIN_TOKENIZERS.contains(normalizedName)) {
            return;
        }
        if (expectedType == IndexPolicyTypeEnum.TOKEN_FILTER
                && IndexPolicy.BUILTIN_TOKEN_FILTERS.contains(normalizedName)) {
            return;
        }
        if (expectedType == IndexPolicyTypeEnum.CHAR_FILTER
                && IndexPolicy.BUILTIN_CHAR_FILTERS.contains(normalizedName)) {
            return;
        }
        throw new DdlException("Referenced " + expectedType + " policy '" + name + "' does not exist");
    }

    private void validateTokenizerProperties(Map<String, String> properties) throws DdlException {
        String type = properties.get(IndexPolicy.PROP_TYPE);
        if (type == null || type.isEmpty()) {
            throw new DdlException("TOKENIZER must specify a 'type' property");
        }
        PolicyPropertyValidator validator;
        switch (type) {
            case "empty":
                validator = new NoOperationValidator("empty tokenizer");
                break;
            case "ngram":
                validator = new NGramTokenizerValidator();
                break;
            case "edge_ngram":
                validator = new EdgeNGramTokenizerValidator();
                break;
            case "standard":
                validator = new StandardTokenizerValidator();
                break;
            case "keyword":
                validator = new NoOperationValidator("keyword tokenizer");
                break;
            case "char_group":
                validator = new CharGroupTokenizerValidator();
                break;
            case "pinyin":
                validator = new PinyinTokenizerValidator();
                break;
            case "icu":
                validator = new ICUTokenizerValidator();
                break;
            case "basic":
                validator = new BasicTokenizerValidator();
                break;
            case "ik_smart":
            case "ik_max_word":
                validator = new NoOperationValidator(type + " tokenizer");
                break;
            default:
                Set<String> userFacingTypes = IndexPolicy.BUILTIN_TOKENIZERS.stream()
                        .filter(t -> !t.equals("empty"))
                        .collect(Collectors.toSet());
                throw new DdlException("Unsupported tokenizer type: " + type
                        + ". Supported types: " + userFacingTypes);
        }
        validator.validate(properties);
    }

    private void validateTokenFilterProperties(Map<String, String> properties) throws DdlException {
        String type = properties.get(IndexPolicy.PROP_TYPE);
        if (type == null || type.isEmpty()) {
            throw new DdlException("TOKEN_FILTER must specify a 'type' property");
        }
        PolicyPropertyValidator validator;
        switch (type) {
            case "empty":
                validator = new NoOperationValidator("empty token filter");
                break;
            case "asciifolding":
                validator = new AsciiFoldingTokenFilterValidator();
                break;
            case "word_delimiter":
                validator = new WordDelimiterTokenFilterValidator();
                break;
            case "lowercase":
                validator = new NoOperationValidator("lowercase token filter");
                break;
            case "pinyin":
                validator = new PinyinTokenFilterValidator();
                break;
            case "icu_normalizer":
                validator = new ICUNormalizerTokenFilterValidator();
                break;
            default:
                Set<String> userFacingTypes = IndexPolicy.BUILTIN_TOKEN_FILTERS.stream()
                        .filter(t -> !t.equals("empty"))
                        .collect(Collectors.toSet());
                throw new DdlException("Unsupported token filter type: " + type
                        + ". Supported types: " + userFacingTypes);
        }
        validator.validate(properties);
    }

    private void validateCharFilterProperties(Map<String, String> properties) throws DdlException {
        String type = properties.get(IndexPolicy.PROP_TYPE);
        if (type == null || type.isEmpty()) {
            throw new DdlException("CHAR_FILTER must specify a 'type' property");
        }
        PolicyPropertyValidator validator;
        switch (type) {
            case "empty":
                validator = new NoOperationValidator("empty char filter");
                break;
            case "char_replace":
                validator = new CharReplaceCharFilterValidator();
                break;
            case "icu_normalizer":
                validator = new ICUNormalizerCharFilterValidator();
                break;
            default:
                Set<String> userFacingTypes = IndexPolicy.BUILTIN_CHAR_FILTERS.stream()
                        .filter(t -> !t.equals("empty"))
                        .collect(Collectors.toSet());
                throw new DdlException("Unsupported char filter type: " + type
                        + ". Supported types: " + userFacingTypes);
        }
        validator.validate(properties);
    }

    public void dropIndexPolicy(boolean isIfExists, String indexPolicyName,
            IndexPolicyTypeEnum type) throws DdlException, AnalysisException {
        writeLock();
        try {
            IndexPolicy policyToDrop = getPolicyByNameLocked(indexPolicyName);
            if (policyToDrop == null) {
                if (isIfExists) {
                    return;
                }
                throw new DdlException("index policy " + indexPolicyName + " does not exist");
            }
            if (policyToDrop.getType() != type) {
                throw new DdlException("Cannot drop " + policyToDrop.getType() + " policy '"
                        + indexPolicyName + "' by DROP " + type + " statement.");
            }
            if (policyToDrop.getType() == IndexPolicyTypeEnum.ANALYZER) {
                checkAnalyzerNotUsedByIndex(policyToDrop);
            } else if (policyToDrop.getType() == IndexPolicyTypeEnum.NORMALIZER) {
                checkNormalizerNotUsedByIndex(policyToDrop);
            }
            if (policyToDrop.getType() == IndexPolicyTypeEnum.TOKENIZER
                    || policyToDrop.getType() == IndexPolicyTypeEnum.TOKEN_FILTER
                    || policyToDrop.getType() == IndexPolicyTypeEnum.CHAR_FILTER) {
                checkPolicyNotReferenced(policyToDrop);
            }
            long id = policyToDrop.getId();
            idToIndexPolicy.remove(id);
            unregisterPolicyNameLocked(policyToDrop);
            Env.getCurrentEnv().getEditLog().logDropIndexPolicy(new DropIndexPolicyLog(id));
        } finally {
            writeUnlock();
        }
        LOG.info("Drop index policy success: {}", indexPolicyName);
    }

    /**
     * Check if an analyzer is used by any inverted index.
     *
     * <p><b>PERFORMANCE WARNING:</b> This method performs a full scan of all databases,
     * tables, and indexes. In large-scale clusters with many tables, this can be slow.
     * Consider maintaining a reverse index (analyzer -> tables) if this becomes a bottleneck.
     *
     * @param analyzer the analyzer policy to check
     * @throws DdlException if the analyzer is in use by any index
     */
    private void checkAnalyzerNotUsedByIndex(IndexPolicy analyzer) throws DdlException {
        List<Database> databases = Env.getCurrentEnv().getInternalCatalog().getDbs();
        for (Database db : databases) {
            List<Table> tables = db.getTables();
            for (Table table : tables) {
                if (table instanceof OlapTable) {
                    OlapTable olapTable = (OlapTable) table;
                    for (Index index : olapTable.getIndexes()) {
                        Map<String, String> properties = index.getProperties();
                        String indexAnalyzer = properties == null ? null
                                : properties.get(IndexPolicy.PROP_ANALYZER);
                        if (indexBindsPolicyLocked(indexAnalyzer, IndexPolicy.BUILTIN_ANALYZERS, analyzer)) {
                            throw new DdlException("the analyzer " + analyzer.getName() + " is used by index: "
                                    + index.getIndexName() + " in table: "
                                    + db.getFullName() + "." + table.getName());
                        }
                    }
                }
            }
        }
    }

    /**
     * Check if a normalizer is used by any inverted index.
     *
     * <p><b>PERFORMANCE WARNING:</b> This method performs a full scan of all databases,
     * tables, and indexes. In large-scale clusters with many tables, this can be slow.
     * Consider maintaining a reverse index (normalizer -> tables) if this becomes a bottleneck.
     *
     * @param normalizer the normalizer policy to check
     * @throws DdlException if the normalizer is in use by any index
     */
    private void checkNormalizerNotUsedByIndex(IndexPolicy normalizer) throws DdlException {
        List<Database> databases = Env.getCurrentEnv().getInternalCatalog().getDbs();
        for (Database db : databases) {
            List<Table> tables = db.getTables();
            for (Table table : tables) {
                if (table instanceof OlapTable) {
                    OlapTable olapTable = (OlapTable) table;
                    for (Index index : olapTable.getIndexes()) {
                        Map<String, String> properties = index.getProperties();
                        String indexNormalizer = properties == null ? null
                                : properties.get(IndexPolicy.PROP_NORMALIZER);
                        if (indexBindsPolicyLocked(indexNormalizer, IndexPolicy.BUILTIN_NORMALIZERS, normalizer)) {
                            throw new DdlException("the normalizer " + normalizer.getName() + " is used by index: "
                                    + index.getIndexName() + " in table: "
                                    + db.getFullName() + "." + table.getName());
                        }
                    }
                }
            }
        }
    }

    private void checkPolicyNotReferenced(IndexPolicy policy) throws DdlException {
        IndexPolicyTypeEnum policyType = policy.getType();

        for (IndexPolicy otherPolicy : idToIndexPolicy.values()) {
            IndexPolicyTypeEnum otherType = otherPolicy.getType();

            if (otherType != IndexPolicyTypeEnum.ANALYZER
                    && otherType != IndexPolicyTypeEnum.NORMALIZER) {
                continue;
            }

            Map<String, String> properties = otherPolicy.getProperties();
            if (policyType == IndexPolicyTypeEnum.TOKENIZER
                    && otherType == IndexPolicyTypeEnum.ANALYZER) {
                String tokenizer = properties.get(IndexPolicy.PROP_TOKENIZER);
                if (resolvesToPolicyLocked(tokenizer, policy)) {
                    throw new DdlException("Cannot drop " + policyType + " policy '" + policy.getName()
                            + "' as it is referenced by " + otherType + " policy '"
                            + otherPolicy.getName() + "'");
                }
            } else if (policyType == IndexPolicyTypeEnum.TOKEN_FILTER) {
                checkFilterReference(policy, otherType, otherPolicy,
                        properties.get(IndexPolicy.PROP_TOKEN_FILTER));
            } else if (policyType == IndexPolicyTypeEnum.CHAR_FILTER) {
                checkFilterReference(policy, otherType, otherPolicy,
                        properties.get(IndexPolicy.PROP_CHAR_FILTER));
            }
        }
    }

    private boolean resolvesToPolicyLocked(String policyName, IndexPolicy expectedPolicy) {
        IndexPolicy resolvedPolicy = policyName == null ? null : getPolicyByNameLocked(policyName);
        return resolvedPolicy != null && resolvedPolicy.getId() == expectedPolicy.getId();
    }

    // An index's analyzer or normalizer name reaches a policy only when no built-in takes precedence.
    private boolean indexBindsPolicyLocked(String name, Set<String> builtins, IndexPolicy expectedPolicy) {
        return name != null && resolveTopLevelBuiltinLocked(name, builtins) == null
                && resolvesToPolicyLocked(name, expectedPolicy);
    }

    private void checkFilterReference(IndexPolicy policy, IndexPolicyTypeEnum referencingType,
            IndexPolicy referencingPolicy, String filterList) throws DdlException {
        if (filterList != null && !filterList.isEmpty()) {
            for (String filter : filterList.split(",\\s*")) {
                if (resolvesToPolicyLocked(filter, policy)) {
                    throw new DdlException("Cannot drop " + policy.getType() + " policy '" + policy.getName()
                            + "' as it is referenced by " + referencingType + " policy '"
                            + referencingPolicy.getName() + "'");
                }
            }
        }
    }

    public ShowResultSet showIndexPolicy(IndexPolicyTypeEnum type) throws AnalysisException {
        List<List<String>> rows = Lists.newArrayList();
        readLock();
        try {
            for (IndexPolicy policy : idToIndexPolicy.values()) {
                if (policy.isInvalid()) {
                    continue;
                }
                if (type != null && policy.getType() != type) {
                    continue;
                }
                rows.add(policy.getShowInfo());
            }
            return new ShowResultSet(IndexPolicy.INDEX_POLICY_META_DATA, rows);
        } finally {
            readUnlock();
        }
    }

    public void replayCreateIndexPolicy(IndexPolicy indexPolicy) {
        writeLock();
        try {
            warnIfUnsupported(indexPolicy);
            idToIndexPolicy.put(indexPolicy.getId(), indexPolicy);
            registerPolicyNameLocked(indexPolicy);
            LOG.debug("Replayed index policy: id={}, name={}",
                    indexPolicy.getId(), indexPolicy.getName());
        } finally {
            writeUnlock();
        }
    }

    public void replayDropIndexPolicy(DropIndexPolicyLog dropLog) {
        long id = dropLog.getId();
        writeLock();
        try {
            if (!idToIndexPolicy.containsKey(id)) {
                return;
            }
            IndexPolicy indexPolicy = idToIndexPolicy.get(id);
            idToIndexPolicy.remove(id);
            unregisterPolicyNameLocked(indexPolicy);
            LOG.debug("Replayed drop index policy: {}", indexPolicy.getName());
        } finally {
            writeUnlock();
        }
    }

    @Override
    public void write(DataOutput out) throws IOException {
        String json = GsonUtils.GSON.toJson(this);
        Text.writeString(out, json);
    }

    public static IndexPolicyMgr read(DataInput in) throws IOException {
        String json = Text.readString(in);
        IndexPolicyMgr mgr = GsonUtils.GSON.fromJson(json, IndexPolicyMgr.class);
        return mgr;
    }

    @Override
    public void gsonPostProcess() throws IOException {
        writeLock();
        try {
            nameToIndexPolicy.clear();
            exactNameToIndexPolicy.clear();
            idToIndexPolicy.forEach(
                    (id, indexPolicy) -> {
                        warnIfUnsupported(indexPolicy);
                        registerPolicyNameLocked(indexPolicy);
                    });
        } finally {
            writeUnlock();
        }
    }

    private static void warnIfUnsupported(IndexPolicy indexPolicy) {
        if (indexPolicy.isInvalid()) {
            LOG.error("Index policy '{}' (id={}, type={}) is not valid in this version; analyzers"
                    + " referencing it will be rejected. Drop the indexes and policies that depend"
                    + " on it.", indexPolicy.getName(), indexPolicy.getId(),
                    indexPolicy.getProperties().get(IndexPolicy.PROP_TYPE));
        }
    }

}

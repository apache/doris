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

#include "runtime/index_policy/index_policy_mgr.h"

#include <gen_cpp/Exprs_types.h>

#include <algorithm>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <unordered_set>
#include <utility>

#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/analysis/analyzer/custom_analyzer.h"
#include "storage/index/inverted/analysis/normalizer/custom_normalizer.h"

namespace doris {
namespace {

class SingleAnalyzerProvider final : public segment_v2::inverted_index::AnalyzerProvider {
public:
    explicit SingleAnalyzerProvider(TextAnalyzerPtr analyzer) : _analyzer(std::move(analyzer)) {}

    TextAnalyzerPtr get_analyzer() const override { return _analyzer; }

private:
    const TextAnalyzerPtr _analyzer;
};

} // namespace

const std::unordered_set<std::string> IndexPolicyMgr::BUILTIN_NORMALIZERS = {"lowercase"};
const std::unordered_set<std::string> IndexPolicyMgr::PER_CHARACTER_TOKEN_FILTERS = {
        "lowercase", "asciifolding", "icu_normalizer"};

std::string IndexPolicyMgr::trim_name(const std::string& name) {
    std::string result = name;
    boost::algorithm::trim(result);
    return result;
}

std::string IndexPolicyMgr::normalize_name(const std::string& name) {
    std::string result = trim_name(name);
    boost::algorithm::to_lower(result);
    return result;
}

const TIndexPolicy* IndexPolicyMgr::find_policy_by_name_locked(const std::string& name) const {
    const std::string exact_name = trim_name(name);
    if (auto exact_it = _exact_name_to_id.find(exact_name); exact_it != _exact_name_to_id.end()) {
        if (auto policy_it = _policys.find(exact_it->second); policy_it != _policys.end()) {
            return &policy_it->second;
        }
    }

    const std::string normalized_name = normalize_name(name);
    if (auto normalized_it = _name_to_id.find(normalized_name);
        normalized_it != _name_to_id.end()) {
        if (auto policy_it = _policys.find(normalized_it->second); policy_it != _policys.end()) {
            return &policy_it->second;
        }
    }
    return nullptr;
}

void IndexPolicyMgr::register_policy_name_locked(const TIndexPolicy& policy) {
    const std::string exact_name = trim_name(policy.name);
    if (auto exact_it = _exact_name_to_id.find(exact_name);
        exact_it == _exact_name_to_id.end() || policy.id > exact_it->second) {
        _exact_name_to_id[exact_name] = policy.id;
    }

    const std::string normalized_name = normalize_name(policy.name);
    if (auto normalized_it = _name_to_id.find(normalized_name);
        normalized_it != _name_to_id.end()) {
        LOG(WARNING) << "Policies have the same normalized name: " << policy.name
                     << " | Existing authoritative ID: " << normalized_it->second
                     << " | New ID: " << policy.id << " | The higher ID is authoritative";
    }
    if (!_name_to_id.contains(normalized_name) || policy.id > _name_to_id.at(normalized_name)) {
        _name_to_id[normalized_name] = policy.id;
    }
}

void IndexPolicyMgr::unregister_policy_name_locked(const TIndexPolicy& policy) {
    const std::string exact_name = trim_name(policy.name);
    const std::string normalized_name = normalize_name(policy.name);
    if (_exact_name_to_id.contains(exact_name) && _exact_name_to_id.at(exact_name) == policy.id) {
        _exact_name_to_id.erase(exact_name);
    }
    if (_name_to_id.contains(normalized_name) && _name_to_id.at(normalized_name) == policy.id) {
        _name_to_id.erase(normalized_name);
    }
    for (const auto& [remaining_id, remaining] : _policys) {
        if (trim_name(remaining.name) == exact_name ||
            normalize_name(remaining.name) == normalized_name) {
            register_policy_name_locked(remaining);
        }
    }
}

void IndexPolicyMgr::apply_policy_changes(const std::vector<TIndexPolicy>& policys_to_update,
                                          const std::vector<int64_t>& policys_to_delete) {
    LOG(INFO) << "Starting policy changes - "
              << "Updates: " << policys_to_update.size() << " policies, "
              << "Deletions: " << policys_to_delete.size() << " policies";

    std::unique_lock lock(_mutex);
    int32_t success_deletes = 0;
    int32_t success_updates = 0;

    for (auto id : policys_to_delete) {
        if (auto it = _policys.find(id); it != _policys.end()) {
            LOG(INFO) << "Deleting policy - "
                      << "ID: " << id << ", "
                      << "Name: " << it->second.name;
            const TIndexPolicy policy = it->second;
            _policys.erase(it);
            unregister_policy_name_locked(policy);
            ++success_deletes;
        } else {
            LOG(WARNING) << "Delete failed - Policy ID not found: " << id;
        }
    }

    for (const auto& policy : policys_to_update) {
        if (_policys.contains(policy.id)) {
            LOG(ERROR) << "Reject update - Duplicate policy ID: " << policy.id
                       << " | Existing name: " << _policys[policy.id].name
                       << " | New name: " << policy.name;
            continue;
        }
        _policys.emplace(policy.id, policy);
        register_policy_name_locked(policy);
        ++success_updates;
        LOG(INFO) << "Successfully applied policy - "
                  << "ID: " << policy.id << ", "
                  << "Name: " << policy.name << ", "
                  << "Type: " << policy.type;
    }

    LOG(INFO) << "Policy changes completed - "
              << "Deleted: " << success_deletes << "/" << policys_to_delete.size() << ", "
              << "Updated: " << success_updates << "/" << policys_to_update.size() << ", "
              << "Total policies: " << _policys.size();
}

Policys IndexPolicyMgr::get_index_policys() {
    std::shared_lock<std::shared_mutex> r_lock(_mutex);
    return _policys; // Return copy to ensure thread safety after lock release
}

// Resolve a top-level analyzer or normalizer name the way FE validates it: an exact policy
// wins, then the canonical built-in normalizer, then the normalized policy fallback.
const TIndexPolicy* IndexPolicyMgr::find_top_level_policy_locked(const std::string& name,
                                                                 bool* builtin_normalizer) const {
    *builtin_normalizer = false;
    const std::string exact_name = trim_name(name);
    if (auto exact_it = _exact_name_to_id.find(exact_name); exact_it != _exact_name_to_id.end()) {
        if (auto policy_it = _policys.find(exact_it->second); policy_it != _policys.end()) {
            return &policy_it->second;
        }
    }
    if (BUILTIN_NORMALIZERS.contains(normalize_name(name))) {
        *builtin_normalizer = true;
        return nullptr;
    }
    return find_policy_by_name_locked(name);
}

// Hold the lock throughout nested policy resolution so an analyzer observes a consistent
// policy-name mapping and policy set.
TextAnalyzerPtr IndexPolicyMgr::get_policy_by_name(const std::string& name) {
    std::shared_lock lock(_mutex);

    std::string normalized_name = normalize_name(name);
    bool builtin_normalizer = false;
    const auto* index_policy = find_top_level_policy_locked(name, &builtin_normalizer);
    if (index_policy == nullptr) {
        if (builtin_normalizer) {
            return build_builtin_normalizer(normalized_name);
        }
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Policy not found with name: " + name);
    }

    if (index_policy->type == TIndexPolicyType::ANALYZER) {
        return build_analyzer_from_policy(*index_policy);
    } else if (index_policy->type == TIndexPolicyType::NORMALIZER) {
        return build_normalizer_from_policy(*index_policy);
    }

    throw Exception(ErrorCode::INVALID_ARGUMENT, "Policy not found with type: " + name);
}

TextAnalyzerPtr IndexPolicyMgr::get_analyzer_by_name(const std::string& name) {
    std::shared_lock lock(_mutex);
    const std::string normalized_name = normalize_name(name);
    bool builtin_normalizer = false;
    const auto* index_policy = find_top_level_policy_locked(name, &builtin_normalizer);
    if (index_policy == nullptr) {
        if (builtin_normalizer) {
            return build_builtin_normalizer(normalized_name);
        }
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Policy not found with name: " + name);
    }
    if (index_policy->type == TIndexPolicyType::ANALYZER) {
        return build_analyzer_provider_from_config(build_analyzer_config_from_policy(*index_policy))
                ->get_analyzer();
    }
    if (index_policy->type == TIndexPolicyType::NORMALIZER) {
        return build_normalizer_from_policy(*index_policy);
    }
    throw Exception(ErrorCode::INVALID_ARGUMENT, "Analyzer policy not found: " + name);
}

AnalyzerProviderPtr IndexPolicyMgr::get_analyzer_provider_by_name(const std::string& name,
                                                                  std::string* resolved_name,
                                                                  std::string* legacy_name,
                                                                  int64_t* resolved_policy_id) {
    std::shared_lock lock(_mutex);
    if (resolved_name != nullptr) {
        *resolved_name = name;
    }
    if (legacy_name != nullptr) {
        legacy_name->clear();
    }
    const std::string normalized_name = normalize_name(name);
    bool builtin_normalizer = false;
    const auto* index_policy = find_top_level_policy_locked(name, &builtin_normalizer);
    if (resolved_policy_id != nullptr) {
        *resolved_policy_id = index_policy == nullptr ? 0 : index_policy->id;
    }
    if (index_policy == nullptr) {
        if (builtin_normalizer) {
            return std::make_shared<SingleAnalyzerProvider>(
                    build_builtin_normalizer(normalized_name));
        }
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Policy not found with name: " + name);
    }
    if (resolved_name != nullptr) {
        *resolved_name = index_policy->name;
    }
    // A metadata alias must not select a builtin analyzer or normalizer, or a different policy.
    if (legacy_name != nullptr &&
        !segment_v2::inverted_index::InvertedIndexAnalyzer::is_builtin_analyzer(normalized_name) &&
        !BUILTIN_NORMALIZERS.contains(normalized_name) &&
        find_policy_by_name_locked(normalized_name) == index_policy) {
        *legacy_name = normalized_name;
    }
    if (index_policy->type == TIndexPolicyType::ANALYZER) {
        return build_analyzer_provider_from_config(
                build_analyzer_config_from_policy(*index_policy));
    }
    if (index_policy->type == TIndexPolicyType::NORMALIZER) {
        return std::make_shared<SingleAnalyzerProvider>(
                build_normalizer_from_policy(*index_policy));
    }
    throw Exception(ErrorCode::INVALID_ARGUMENT, "Analyzer policy not found: " + name);
}

AnalyzerProviderPtr IndexPolicyMgr::get_search_analyzer_provider(const TSearchAnalyzer& binding) {
    // Validate and build under the same lock. A query-only analyzer can be dropped
    // and recreated while the query is in flight, even when the index is unchanged.
    std::shared_lock lock(_mutex);
    const auto* policy = find_policy_by_name_locked(binding.name);
    if (policy == nullptr || policy->id != binding.policy_id ||
        policy->type != TIndexPolicyType::ANALYZER) {
        throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                        "Search analyzer '{}' (id {}) is not available on this backend",
                        binding.name, binding.policy_id);
    }
    for (const auto& [name, expected_id] : binding.component_ids) {
        const auto* component = find_policy_by_name_locked(name);
        if ((component == nullptr ? 0 : component->id) != expected_id) {
            throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                            "Search analyzer '{}' has a different binding for component '{}'",
                            binding.name, name);
        }
    }
    return build_analyzer_provider_from_config(build_analyzer_config_from_policy(*policy));
}

TextAnalyzerPtr IndexPolicyMgr::get_normalizer_by_name(const std::string& name) {
    std::shared_lock lock(_mutex);
    bool builtin_normalizer = false;
    const auto* index_policy = find_top_level_policy_locked(name, &builtin_normalizer);
    if (index_policy == nullptr) {
        if (builtin_normalizer) {
            return build_builtin_normalizer(normalize_name(name));
        }
        throw Exception(ErrorCode::INVALID_ARGUMENT, "Policy not found with name: " + name);
    }
    return build_normalizer_from_policy(*index_policy);
}

segment_v2::inverted_index::CustomAnalyzerConfigPtr
IndexPolicyMgr::build_analyzer_config_from_policy(const TIndexPolicy& index_policy_analyzer) {
    segment_v2::inverted_index::CustomAnalyzerConfig::Builder builder;

    auto tokenizer_it = index_policy_analyzer.properties.find(PROP_TOKENIZER);
    if (tokenizer_it == index_policy_analyzer.properties.end() || tokenizer_it->second.empty()) {
        throw Exception(
                ErrorCode::INVALID_ARGUMENT,
                "Invalid tokenizer configuration in policy: analyzer must have a tokenizer");
    }

    const auto& tokenizer_name = tokenizer_it->second;
    std::string normalized_tokenizer_name = normalize_name(tokenizer_name);
    if (const auto* tokenizer_policy = find_policy_by_name_locked(tokenizer_name);
        tokenizer_policy != nullptr) {
        // Replayed exact names may collide across families; never build a tokenizer from a
        // filter policy whose factory type happens to be a tokenizer type as well.
        if (tokenizer_policy->type != TIndexPolicyType::TOKENIZER) {
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "Referenced policy '" + tokenizer_name + "' has type " +
                                    to_string(tokenizer_policy->type) + " but expected " +
                                    to_string(TIndexPolicyType::TOKENIZER));
        }
        auto type_it = tokenizer_policy->properties.find(PROP_TYPE);
        if (type_it == tokenizer_policy->properties.end()) {
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "Invalid tokenizer configuration in policy: " + tokenizer_name);
        }

        segment_v2::inverted_index::Settings settings;
        for (const auto& prop : tokenizer_policy->properties) {
            if (prop.first != PROP_TYPE) {
                settings.set(prop.first, prop.second);
            }
        }
        builder.with_tokenizer_config(type_it->second, settings);
    } else {
        builder.with_tokenizer_config(normalized_tokenizer_name, {});
    }

    process_filter_configs(index_policy_analyzer, PROP_CHAR_FILTER, TIndexPolicyType::CHAR_FILTER,
                           "char filter",
                           [&builder](const std::string& name,
                                      const segment_v2::inverted_index::Settings& settings) {
                               builder.add_char_filter_config(name, settings);
                           });

    process_filter_configs(index_policy_analyzer, PROP_TOKEN_FILTER, TIndexPolicyType::TOKEN_FILTER,
                           "token filter",
                           [&builder](const std::string& name,
                                      const segment_v2::inverted_index::Settings& settings) {
                               builder.add_token_filter_config(name, settings);
                           });

    return builder.build();
}

AnalyzerProviderPtr IndexPolicyMgr::build_analyzer_provider_from_config(
        segment_v2::inverted_index::CustomAnalyzerConfigPtr config) {
    return std::make_shared<segment_v2::inverted_index::CustomAnalyzerProvider>(std::move(config));
}

TextAnalyzerPtr IndexPolicyMgr::build_analyzer_from_policy(
        const TIndexPolicy& index_policy_analyzer) {
    return build_analyzer_provider_from_config(
                   build_analyzer_config_from_policy(index_policy_analyzer))
            ->get_analyzer();
}

TextAnalyzerPtr IndexPolicyMgr::build_normalizer_from_policy(
        const TIndexPolicy& index_policy_normalizer) {
    segment_v2::inverted_index::CustomNormalizerConfig::Builder builder;

    process_filter_configs(index_policy_normalizer, PROP_CHAR_FILTER, TIndexPolicyType::CHAR_FILTER,
                           "char filter",
                           [&builder](const std::string& name,
                                      const segment_v2::inverted_index::Settings& settings) {
                               builder.add_char_filter_config(name, settings);
                           });

    process_filter_configs(
            index_policy_normalizer, PROP_TOKEN_FILTER, TIndexPolicyType::TOKEN_FILTER,
            "token filter",
            [&](const std::string& name, const segment_v2::inverted_index::Settings& settings) {
                // An analyzer's filters that split or drop tokens are not part of
                // its normalization.
                if (index_policy_normalizer.type == TIndexPolicyType::NORMALIZER ||
                    PER_CHARACTER_TOKEN_FILTERS.contains(name)) {
                    builder.add_token_filter_config(name, settings);
                }
            });

    auto custom_normalizer_config = builder.build();
    if (index_policy_normalizer.type == TIndexPolicyType::ANALYZER &&
        custom_normalizer_config->get_char_filter_configs().empty() &&
        custom_normalizer_config->get_token_filter_configs().empty()) {
        return nullptr;
    }
    return segment_v2::inverted_index::CustomNormalizer::build_custom_normalizer(
            custom_normalizer_config);
}

void IndexPolicyMgr::process_filter_configs(
        const TIndexPolicy& index_policy_analyzer, const std::string& prop_name,
        TIndexPolicyType::type expected_type, const std::string& error_prefix,
        std::function<void(const std::string&, const segment_v2::inverted_index::Settings&)>
                add_config_func) {
    auto filter_it = index_policy_analyzer.properties.find(prop_name);
    if (filter_it == index_policy_analyzer.properties.end()) {
        return;
    }

    std::vector<std::string> filter_strs;
    boost::split(filter_strs, filter_it->second, boost::is_any_of(","));

    for (auto& filter_name : filter_strs) {
        boost::trim(filter_name);
        if (filter_name.empty()) {
            continue;
        }

        std::string normalized_filter_name = normalize_name(filter_name);
        if (const auto* filter_policy = find_policy_by_name_locked(filter_name);
            filter_policy != nullptr) {
            // Nested filter policy
            if (filter_policy->type != expected_type) {
                throw Exception(ErrorCode::INVALID_ARGUMENT,
                                "Referenced policy '" + filter_name + "' has type " +
                                        to_string(filter_policy->type) + " but expected " +
                                        to_string(expected_type));
            }
            auto type_it = filter_policy->properties.find(PROP_TYPE);
            if (type_it == filter_policy->properties.end()) {
                throw Exception(
                        ErrorCode::INVALID_ARGUMENT,
                        "Invalid " + error_prefix + " configuration in policy: " + filter_name);
            }

            segment_v2::inverted_index::Settings settings;
            for (const auto& prop : filter_policy->properties) {
                if (prop.first != PROP_TYPE) {
                    settings.set(prop.first, prop.second);
                }
            }
            add_config_func(type_it->second, settings);
        } else {
            // Simple filter
            add_config_func(normalized_filter_name, {});
        }
    }
}

bool IndexPolicyMgr::is_builtin_normalizer(const std::string& name) {
    return BUILTIN_NORMALIZERS.contains(name);
}

TextAnalyzerPtr IndexPolicyMgr::build_builtin_normalizer(const std::string& name) {
    using namespace segment_v2::inverted_index;

    if (name == "lowercase") {
        CustomNormalizerConfig::Builder builder;
        builder.add_token_filter_config("lowercase", Settings {});
        auto config = builder.build();
        return CustomNormalizer::build_custom_normalizer(config);
    }

    throw Exception(ErrorCode::INVALID_ARGUMENT, "Unknown builtin normalizer: " + name);
}

} // namespace doris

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

#include "exec/runtime_filter/runtime_filter_consumer.h"

#include <algorithm>

#include "core/block/block.h"
#include "exec/runtime_filter/runtime_filter_selectivity.h"
#include "exprs/minmax_predicate.h"
#include "exprs/vbloom_predicate.h"
#include "exprs/vdirect_in_predicate.h"
#include "runtime/runtime_profile.h"

namespace doris {
Status RuntimeFilterConsumer::_apply_ready_expr(std::vector<RuntimeFilterExprPtr>& push_exprs) {
    _check_state({State::READY});
    _set_state(State::APPLIED);

    if (_wrapper->get_state() != RuntimeFilterWrapper::State::READY) {
        _wrapper->check_state({RuntimeFilterWrapper::State::DISABLED});
        return Status::OK();
    }

    auto origin_size = push_exprs.size();
    RETURN_IF_ERROR(_get_push_exprs(push_exprs, _probe_expr));

    if (has_remote_target() && stage() == 0 &&
        RuntimeFilterBitmap::supports(_wrapper->filter_id())) {
        _dedup_skipped_rows = std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0, 1);
        using DedupComponent = RuntimeFilterExpr::DedupComponent;
        if (_wrapper->get_real_type() == RuntimeFilterType::MINMAX_FILTER) {
            DCHECK_EQ(push_exprs.size(), origin_size + 2);
            push_exprs[origin_size]->track_block_evaluation(DedupComponent::MAX,
                                                            _dedup_skipped_rows);
            push_exprs[origin_size + 1]->track_block_evaluation(DedupComponent::MIN,
                                                                _dedup_skipped_rows);
        } else {
            DCHECK_EQ(push_exprs.size(), origin_size + 1);
            push_exprs.back()->track_block_evaluation(DedupComponent::SINGLE, _dedup_skipped_rows);
        }
    }

    for (auto i = origin_size; i < push_exprs.size(); i++) {
        push_exprs[i]->attach_profile_counter(_rf_input, _rf_filter, _always_true_counter);
    }
    return Status::OK();
}

Status RuntimeFilterConsumer::acquire_expr(std::vector<RuntimeFilterExprPtr>& push_exprs) {
    std::unique_lock<std::recursive_mutex> l(_rmtx);
    if (_rf_state == State::READY) {
        RETURN_IF_ERROR(_apply_ready_expr(push_exprs));
    }
    // A timerless receiver or a short-circuited probe opens without waiting for publication.
    if (_rf_state == State::NOT_READY &&
        !std::ranges::all_of(_filter_timer, &RuntimeFilterTimer::wait_bypassed)) {
        _set_state(State::TIMEOUT);
    }
    return Status::OK();
}

Status RuntimeFilterConsumer::publish_remote(
        const std::vector<std::shared_ptr<RuntimeFilterConsumer>>& filters,
        const PPublishFilterRequestV2& request, butil::IOBufAsZeroCopyInputStream* data) {
    // Retried RPCs must not assign into a set already held by scanners. Share the first
    // published wrapper for this stage without holding two consumer locks.
    RuntimeFilterConsumer* first = nullptr;
    for (const auto& consumer : filters) {
        if (consumer->stage() != request.stage()) {
            continue;
        }
        if (!first) {
            first = consumer.get();
        }
        std::scoped_lock lock(consumer->_rmtx);
        const auto state = consumer->_rf_state.load();
        if (state == State::READY || state == State::APPLIED) {
            continue;
        }
        if (consumer.get() == first) {
            RETURN_IF_ERROR(first->_wrapper->assign(request, data));
        }
        consumer->signal(first);
    }
    return Status::OK();
}

void RuntimeFilterConsumer::signal(RuntimeFilter* other) {
    std::unique_lock<std::recursive_mutex> l(_rmtx);
    COUNTER_SET(_wait_timer, int64_t((MonotonicMillis() - _registration_time) * NANOS_PER_MILLIS));
    _set_state(State::READY, other->_wrapper);
    if (!_filter_timer.empty()) {
        for (auto& timer : _filter_timer) {
            timer->call_ready();
        }
    }
}

std::shared_ptr<RuntimeFilterTimer> RuntimeFilterConsumer::create_filter_timer(
        std::shared_ptr<Dependency> dependencies, std::optional<int32_t> max_wait_time_ms) {
    std::unique_lock<std::recursive_mutex> l(_rmtx);
    if (max_wait_time_ms) {
        _rf_wait_time_ms = std::min(_rf_wait_time_ms, *max_wait_time_ms);
    }
    auto timer = std::make_shared<RuntimeFilterTimer>(_registration_time, _rf_wait_time_ms,
                                                      dependencies);
    if (max_wait_time_ms && _rf_wait_time_ms <= 0) {
        // Only a sibling waits. Mark this Exchange filter as bypassed for acquire_expr().
        dependencies->set_always_ready();
    } else if (_rf_state == State::READY) {
        // A publisher can reach the consumer between registration and timer creation.
        timer->call_ready();
    }
    _filter_timer.push_back(timer);
    return timer;
}

Status RuntimeFilterConsumer::_get_push_exprs(std::vector<RuntimeFilterExprPtr>& container,
                                              const TExpr& probe_expr) {
    // TODO: `VExprContextSPtr` is not need, we should just create an expr.
    VExprContextSPtr probe_ctx;
    RETURN_IF_ERROR(VExpr::create_expr_tree(probe_expr, probe_ctx));

    auto real_filter_type = _wrapper->get_real_type();
    bool null_aware = _wrapper->contain_null();

    // Determine sampling frequency for the always_true optimization.
    // This will be propagated to VExprContext in RuntimeFilterExpr::open().
    int sampling_frequency = _wrapper->disable_always_true_logic()
                                     ? RuntimeFilterSelectivity::DISABLE_SAMPLING
                                     : config::runtime_filter_sampling_frequency;

    switch (real_filter_type) {
    case RuntimeFilterType::IN_FILTER: {
        TTypeDesc type_desc = create_type_desc(PrimitiveType::TYPE_BOOLEAN);
        type_desc.__set_is_nullable(false);
        TExprNode node;
        node.__set_type(type_desc);
        // NULL_AWARE_IN_PRED predicate will do not push down to olap
        node.__set_node_type(null_aware ? TExprNodeType::NULL_AWARE_IN_PRED
                                        : TExprNodeType::IN_PRED);
        node.in_predicate.__set_is_not_in(false);
        node.__set_opcode(TExprOpcode::FILTER_IN);
        node.__set_is_nullable(false);
        auto in_pred = VDirectInPredicate::create_shared(node, _wrapper->hybrid_set(), true);
        in_pred->add_child(probe_ctx->root());
        auto wrapper = RuntimeFilterExpr::create_shared(
                node, in_pred, get_in_list_ignore_thredhold(_wrapper->hybrid_set()->size()),
                null_aware, _wrapper->filter_id(), sampling_frequency, _wrapper);
        container.push_back(wrapper);
        break;
    }
    case RuntimeFilterType::MIN_FILTER: {
        // create min filter
        VExprSPtr min_pred;
        TExprNode min_pred_node;
        RETURN_IF_ERROR(create_vbin_predicate(probe_ctx->root()->data_type(), TExprOpcode::GE,
                                              min_pred, &min_pred_node, null_aware));
        VExprSPtr min_literal;
        RETURN_IF_ERROR(create_literal(probe_ctx->root()->data_type(),
                                       _wrapper->minmax_func()->get_min(), min_literal));
        min_pred->add_child(probe_ctx->root());
        min_pred->add_child(min_literal);
        if (null_aware) {
            return Status::InternalError("only min predicate do not support null aware");
        }
        container.push_back(RuntimeFilterExpr::create_shared(
                min_pred_node, min_pred, get_comparison_ignore_thredhold(), null_aware,
                _wrapper->filter_id(), sampling_frequency));
        break;
    }
    case RuntimeFilterType::MAX_FILTER: {
        VExprSPtr max_pred;
        // create max filter
        TExprNode max_pred_node;
        RETURN_IF_ERROR(create_vbin_predicate(probe_ctx->root()->data_type(), TExprOpcode::LE,
                                              max_pred, &max_pred_node, null_aware));
        VExprSPtr max_literal;
        RETURN_IF_ERROR(create_literal(probe_ctx->root()->data_type(),
                                       _wrapper->minmax_func()->get_max(), max_literal));
        max_pred->add_child(probe_ctx->root());
        max_pred->add_child(max_literal);
        if (null_aware) {
            return Status::InternalError("only max predicate do not support null aware");
        }
        container.push_back(RuntimeFilterExpr::create_shared(
                max_pred_node, max_pred, get_comparison_ignore_thredhold(), null_aware,
                _wrapper->filter_id(), sampling_frequency));
        break;
    }
    case RuntimeFilterType::MINMAX_FILTER: {
        VExprSPtr max_pred;
        // create max filter
        TExprNode max_pred_node;
        RETURN_IF_ERROR(create_vbin_predicate(probe_ctx->root()->data_type(), TExprOpcode::LE,
                                              max_pred, &max_pred_node, null_aware));
        VExprSPtr max_literal;
        RETURN_IF_ERROR(create_literal(probe_ctx->root()->data_type(),
                                       _wrapper->minmax_func()->get_max(), max_literal));
        max_pred->add_child(probe_ctx->root());
        max_pred->add_child(max_literal);
        container.push_back(RuntimeFilterExpr::create_shared(
                max_pred_node, max_pred, get_comparison_ignore_thredhold(), null_aware,
                _wrapper->filter_id(), sampling_frequency));

        VExprContextSPtr new_probe_ctx;
        RETURN_IF_ERROR(VExpr::create_expr_tree(probe_expr, new_probe_ctx));

        // create min filter
        VExprSPtr min_pred;
        TExprNode min_pred_node;
        RETURN_IF_ERROR(create_vbin_predicate(new_probe_ctx->root()->data_type(), TExprOpcode::GE,
                                              min_pred, &min_pred_node, null_aware));
        VExprSPtr min_literal;
        RETURN_IF_ERROR(create_literal(new_probe_ctx->root()->data_type(),
                                       _wrapper->minmax_func()->get_min(), min_literal));
        min_pred->add_child(new_probe_ctx->root());
        min_pred->add_child(min_literal);
        container.push_back(RuntimeFilterExpr::create_shared(
                min_pred_node, min_pred, get_comparison_ignore_thredhold(), null_aware,
                _wrapper->filter_id(), sampling_frequency));
        break;
    }
    case RuntimeFilterType::BLOOM_FILTER: {
        // create a bloom filter
        TTypeDesc type_desc = create_type_desc(PrimitiveType::TYPE_BOOLEAN);
        type_desc.__set_is_nullable(false);
        TExprNode node;
        node.__set_type(type_desc);
        node.__set_node_type(TExprNodeType::BLOOM_PRED);
        node.__set_opcode(TExprOpcode::RT_FILTER);
        node.__set_is_nullable(false);
        auto bloom_pred = VBloomPredicate::create_shared(node);
        bloom_pred->set_filter(_wrapper->bloom_filter_func());
        bloom_pred->add_child(probe_ctx->root());
        auto wrapper = RuntimeFilterExpr::create_shared(
                node, bloom_pred, get_bloom_filter_ignore_thredhold(), null_aware,
                _wrapper->filter_id(), sampling_frequency);
        container.push_back(wrapper);
        break;
    }
    default:
        return Status::InternalError("unknown runtime filter type: {}", int(real_filter_type));
    }
    return Status::OK();
}

void RuntimeFilterConsumer::collect_realtime_profile(RuntimeProfile* parent_operator_profile) {
    std::unique_lock<std::recursive_mutex> l(_rmtx);
    if (parent_operator_profile == nullptr) {
        LOG(WARNING) << "parent_operator_profile is nullptr in "
                        "RuntimeFilterConsumer::collect_realtime_profile";
        return;
    }
    int filter_id = -1;
    {
        // since debug_string will read from  RuntimeFilter::_wrapper
        // and it is a shared_ptr, instead of a atomic_shared_ptr
        // so it is not thread safe
        filter_id = _wrapper->filter_id();
        parent_operator_profile->add_description(fmt::format("RF{} Info", filter_id),
                                                 debug_string(), "RuntimeFilterInfo");
    }

    // Counter* is owned by RuntimeProfile, so no need to free.
    RuntimeProfile::Counter* c = parent_operator_profile->add_counter(
            fmt::format("RF{} InputRows", filter_id), TUnit::UNIT, "RuntimeFilterInfo", 1);
    c->update(_rf_input->value());

    c = parent_operator_profile->add_counter(fmt::format("RF{} FilterRows", filter_id), TUnit::UNIT,
                                             "RuntimeFilterInfo", 1);
    c->update(_rf_filter->value());
    c = parent_operator_profile->add_counter(fmt::format("RF{} WaitTime", filter_id),
                                             TUnit::TIME_NS, "RuntimeFilterInfo", 1);
    c->update(_wait_timer->value());

    c = parent_operator_profile->add_counter(fmt::format("RF{} AlwaysTrueFilterRows", filter_id),
                                             TUnit::UNIT, "RuntimeFilterInfo", 1);
    c->update(_always_true_counter->value());
    if (_dedup_skipped_rows != nullptr) {
        c = parent_operator_profile->add_counter(fmt::format("RF{} AlreadyAppliedRows", filter_id),
                                                 TUnit::UNIT, "RuntimeFilterInfo", 1);
        c->update(_dedup_skipped_rows->value());
    }
}

} // namespace doris

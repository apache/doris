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

#include "exprs/regexp_jit.h"

#include <llvm/ExecutionEngine/Orc/LLJIT.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Intrinsics.h>
#include <llvm/IR/Verifier.h>
#include <llvm/Support/TargetSelect.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/check.h"
#include "exprs/regexp_jit_program.h"

namespace doris {

namespace {

using regexp_jit::MatcherOp;
using regexp_jit::OpKind;

class MatcherEmitter {
public:
    MatcherEmitter(llvm::Module& module, const std::vector<MatcherOp>& program)
            : _builder(module.getContext()), _program(program) {
        auto* type = llvm::FunctionType::get(
                _builder.getInt32Ty(),
                {_builder.getPtrTy(), _builder.getInt64Ty(), _builder.getPtrTy()}, false);
        _function = llvm::Function::Create(type, llvm::Function::ExternalLinkage, "regexp_match",
                                           module);
        _input = _function->getArg(0);
        _size = _function->getArg(1);
        _capture = _function->getArg(2);
    }

    void emit() {
        auto* entry = block("entry");
        auto* fail = block("no_match");
        _builder.SetInsertPoint(fail);
        _builder.CreateRet(_builder.getInt32(0));
        _builder.SetInsertPoint(entry);
        emit_from(0, _builder.getInt64(0), nullptr, nullptr, fail);
    }

private:
    llvm::BasicBlock* block(llvm::StringRef name) {
        return llvm::BasicBlock::Create(_builder.getContext(), name, _function);
    }

    llvm::Value* input_at(llvm::Value* offset) {
        return _builder.CreateInBoundsGEP(_builder.getInt8Ty(), _input, offset);
    }

    void require(llvm::Value* condition, llvm::BasicBlock* fail) {
        auto* success = block("continue");
        _builder.CreateCondBr(condition, success, fail);
        _builder.SetInsertPoint(success);
    }

    llvm::Value* match_literal(std::string_view literal, llvm::Value* pos, llvm::BasicBlock* fail) {
        auto* size = _builder.getInt64(literal.size());
        require(_builder.CreateICmpUGE(_builder.CreateSub(_size, pos), size), fail);
        llvm::Value* equal = _builder.getTrue();
        for (size_t i = 0; i < literal.size(); ++i) {
            auto* address = input_at(_builder.CreateAdd(pos, _builder.getInt64(i)));
            auto* byte = _builder.CreateLoad(_builder.getInt8Ty(), address);
            auto* same = _builder.CreateICmpEQ(byte, _builder.getInt8(literal[i]));
            equal = _builder.CreateAnd(equal, same);
        }
        require(equal, fail);
        return _builder.CreateAdd(pos, size);
    }

    llvm::Value* match_any_char(llvm::Value* pos, llvm::BasicBlock* fail) {
        require(_builder.CreateICmpULT(pos, _size), fail);
        // Like scan_until and TAIL, the matcher assumes valid UTF-8. At a
        // code point boundary the leading byte determines the entire width.
        auto* lead = _builder.CreateLoad(_builder.getInt8Ty(), input_at(pos));
        llvm::Value* width = _builder.getInt64(1);
        constexpr uint8_t thresholds[] = {0xc0, 0xe0, 0xf0};
        for (auto threshold : thresholds) {
            auto* extra = _builder.CreateICmpUGE(lead, _builder.getInt8(threshold));
            width = _builder.CreateAdd(width, _builder.CreateZExt(extra, _builder.getInt64Ty()));
        }
        require(_builder.CreateICmpUGE(_builder.CreateSub(_size, pos), width), fail);
        return _builder.CreateAdd(pos, width);
    }

    llvm::Value* scan_until(uint8_t delimiter, llvm::Value* pos) {
        auto* entry = _builder.GetInsertBlock();
        auto* loop = block("scan");
        auto* vector = block("scan_vector");
        auto* hit = block("scan_hit");
        auto* skip = block("scan_next_vector");
        auto* tail = block("scan_tail");
        auto* check_byte = block("scan_byte");
        auto* advance = block("scan_next_byte");
        auto* done = block("scan_done");
        auto* width = _builder.getInt64(16);
        auto* needle = _builder.getInt8(delimiter);

        _builder.CreateBr(loop);
        _builder.SetInsertPoint(loop);
        auto* cursor = _builder.CreatePHI(_builder.getInt64Ty(), 3);
        cursor->addIncoming(pos, entry);
        auto* remaining = _builder.CreateSub(_size, cursor);
        _builder.CreateCondBr(_builder.CreateICmpUGE(remaining, width), vector, tail);

        _builder.SetInsertPoint(vector);
        auto* vector_type = llvm::FixedVectorType::get(_builder.getInt8Ty(), 16);
        auto* bytes = _builder.CreateAlignedLoad(vector_type, input_at(cursor), llvm::Align(1));
        auto* lanes = _builder.CreateICmpEQ(bytes, _builder.CreateVectorSplat(16, needle));
        auto* mask = _builder.CreateBitCast(lanes, _builder.getInt16Ty());
        _builder.CreateCondBr(_builder.CreateIsNull(mask), skip, hit);

        _builder.SetInsertPoint(skip);
        cursor->addIncoming(_builder.CreateAdd(cursor, width), skip);
        _builder.CreateBr(loop);

        _builder.SetInsertPoint(hit);
        auto* first_lane =
                _builder.CreateBinaryIntrinsic(llvm::Intrinsic::cttz, mask, _builder.getTrue());
        auto* first_hit =
                _builder.CreateAdd(cursor, _builder.CreateZExt(first_lane, _builder.getInt64Ty()));
        _builder.CreateBr(done);

        _builder.SetInsertPoint(tail);
        _builder.CreateCondBr(_builder.CreateICmpEQ(cursor, _size), done, check_byte);

        _builder.SetInsertPoint(check_byte);
        auto* byte = _builder.CreateLoad(_builder.getInt8Ty(), input_at(cursor));
        _builder.CreateCondBr(_builder.CreateICmpEQ(byte, needle), done, advance);

        _builder.SetInsertPoint(advance);
        cursor->addIncoming(_builder.CreateAdd(cursor, _builder.getInt64(1)), advance);
        _builder.CreateBr(loop);

        _builder.SetInsertPoint(done);
        auto* end = _builder.CreatePHI(_builder.getInt64Ty(), 3);
        end->addIncoming(first_hit, hit);
        end->addIncoming(cursor, tail);
        end->addIncoming(cursor, check_byte);
        return end;
    }

    void emit_from(size_t index, llvm::Value* pos, llvm::Value* capture_begin,
                   llvm::Value* capture_end, llvm::BasicBlock* fail) {
        for (; index < _program.size(); ++index) {
            const auto& op = _program[index];
            switch (op.kind) {
            case OpKind::LITERAL:
                pos = match_literal(op.literal, pos, fail);
                break;
            case OpKind::OPTIONAL_LITERAL:
            case OpKind::OPTIONAL_LITERAL_THEN_ANY: {
                // A matching optional prefix can still prevent the rest from
                // matching. For example https://www./ must capture "www.".
                auto* retry = block("skip_optional");
                auto* next = match_literal(op.literal, pos, retry);
                if (op.kind == OpKind::OPTIONAL_LITERAL_THEN_ANY) {
                    next = match_any_char(next, retry);
                }
                emit_from(index + 1, next, capture_begin, capture_end, retry);
                _builder.SetInsertPoint(retry);
                break;
            }
            case OpKind::CAPTURE_BEGIN:
                capture_begin = pos;
                break;
            case OpKind::CAPTURE_END:
                capture_end = pos;
                break;
            case OpKind::UNTIL_DELIMITER: {
                auto* end = scan_until(op.delimiter, pos);
                require(_builder.CreateICmpNE(end, pos), fail);
                pos = end;
                break;
            }
            case OpKind::TAIL:
                pos = _size;
                break;
            }
        }
        DCHECK(capture_begin);
        DCHECK(capture_end);
        require(_builder.CreateICmpEQ(pos, _size), fail);
        _builder.CreateStore(capture_begin, _capture);
        auto* end_slot =
                _builder.CreateInBoundsGEP(_builder.getInt64Ty(), _capture, _builder.getInt64(1));
        _builder.CreateStore(capture_end, end_slot);
        _builder.CreateRet(_builder.getInt32(1));
    }

    llvm::IRBuilder<> _builder;
    const std::vector<MatcherOp>& _program;
    llvm::Function* _function;
    llvm::Value* _input;
    llvm::Value* _size;
    llvm::Value* _capture;
};

} // namespace

struct RegexpJitMatcher::Code {
    std::unique_ptr<llvm::orc::LLJIT> jit;
    Function function;
};

std::shared_ptr<RegexpJitMatcher> RegexpJitMatcher::compile(const re2::RE2& regexp) {
    auto program = regexp_jit::lower_program(regexp);
    if (program.empty()) {
        return nullptr;
    }

    static const bool initialized =
            !llvm::InitializeNativeTarget() && !llvm::InitializeNativeTargetAsmPrinter();
    if (!initialized) {
        return nullptr;
    }

    auto jit = llvm::orc::LLJITBuilder().create();
    if (!jit) {
        llvm::consumeError(jit.takeError());
        return nullptr;
    }

    auto context = std::make_unique<llvm::LLVMContext>();
    auto module = std::make_unique<llvm::Module>("regexp_matcher", *context);
    module->setDataLayout((*jit)->getDataLayout());
    module->setTargetTriple((*jit)->getTargetTriple());
    MatcherEmitter(*module, program).emit();
    CHECK(!llvm::verifyModule(*module, &llvm::errs()));

    if (auto error = (*jit)->addIRModule(
                llvm::orc::ThreadSafeModule(std::move(module), std::move(context)))) {
        llvm::consumeError(std::move(error));
        return nullptr;
    }
    auto function = (*jit)->lookup("regexp_match");
    if (!function) {
        llvm::consumeError(function.takeError());
        return nullptr;
    }
    auto code = std::make_unique<Code>(
            Code {.jit = std::move(*jit), .function = function->toPtr<Function>()});
    return std::shared_ptr<RegexpJitMatcher>(new RegexpJitMatcher(std::move(code)));
}

RegexpJitMatcher::Function RegexpJitMatcher::function() const {
    return _code->function;
}

RegexpJitMatcher::RegexpJitMatcher(std::unique_ptr<Code> code) : _code(std::move(code)) {}
RegexpJitMatcher::~RegexpJitMatcher() = default;

} // namespace doris

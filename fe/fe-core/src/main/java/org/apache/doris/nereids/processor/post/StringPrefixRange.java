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

package org.apache.doris.nereids.processor.post;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThanEqual;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.StartsWith;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CoderResult;
import java.nio.charset.StandardCharsets;
import java.util.Set;

/** Turn a positive, constant prefix on an OLAP sort key into ordinary scan predicates. */
final class StringPrefixRange {
    // Bound the size of literals copied into each scan key, including after an IN expansion.
    private static final int MAX_PREFIX_BYTES = 128;

    private StringPrefixRange() {
    }

    static Expression rewrite(Expression predicate, PhysicalOlapScan scan, Set<Expression> conjuncts) {
        if (!(predicate instanceof Like || predicate instanceof StartsWith) || predicate.arity() != 2
                || !(predicate.child(0) instanceof SlotReference)
                || !(predicate.child(1) instanceof StringLikeLiteral)) {
            return predicate;
        }
        SlotReference slot = (SlotReference) predicate.child(0);
        OlapTable table = scan.getTable();
        if (table.isZOrderSort() || table.isUniqKeyMergeOnWriteWithClusterKeys()
                || !isSeekKey(slot, scan, conjuncts)) {
            return predicate;
        }
        String pattern = ((StringLikeLiteral) predicate.child(1)).getStringValue();
        if (pattern.isEmpty() || pattern.indexOf('\0') >= 0) {
            return predicate;
        }

        // LIKE uses the default backslash escape. Leave escaped patterns and explicit ESCAPE
        // to the matcher. starts_with treats all characters, including '%' and '_', literally.
        int end = pattern.length();
        boolean exact = false;
        if (predicate instanceof Like) {
            end = 0;
            while (end < pattern.length() && pattern.charAt(end) != '%' && pattern.charAt(end) != '_') {
                if (pattern.charAt(end) == '\\') {
                    return predicate;
                }
                end++;
            }
            if (end == 0 || end == pattern.length()) {
                return predicate;
            }
            int i = end;
            while (i < pattern.length() && pattern.charAt(i) == '%') {
                i++;
            }
            exact = i == pattern.length();
        }

        // An encoder stops at a complete code point on overflow. Never round an arbitrary byte
        // string through a Java String, which could replace invalid bytes and exclude matches.
        ByteBuffer bytes = ByteBuffer.allocate(MAX_PREFIX_BYTES);
        CoderResult result = StandardCharsets.UTF_8.newEncoder().encode(CharBuffer.wrap(pattern, 0, end), bytes, true);
        if (result.isError()) {
            return predicate;
        }
        int length = bytes.position();
        String lower = new String(bytes.array(), 0, length, StandardCharsets.UTF_8);
        Expression ge = TypeCoercionUtils.processComparisonPredicate(
                new GreaterThanEqual(slot, new VarcharLiteral(lower))).withInferred(true);
        // Incrementing a final ASCII 0x7f or continuation 0xbf yields invalid UTF-8.
        // The lower bound alone is still a necessary condition in that case.
        int last = Byte.toUnsignedInt(bytes.get(length - 1));
        if (last == 0x7f || last == 0xbf) {
            return ExpressionUtils.and(predicate, ge);
        }
        bytes.put(length - 1, (byte) (last + 1));
        String upper = new String(bytes.array(), 0, length, StandardCharsets.UTF_8);
        Expression lt = TypeCoercionUtils.processComparisonPredicate(
                new LessThan(slot, new VarcharLiteral(upper))).withInferred(true);

        // Keep starts_with so Segment::new_iterator preserves pre-index expr ZoneMap pruning
        // on cold segments before loading the short-key index. CHAR padding and MoW primary-key
        // markers require a residual check. NGram bloom filters and SNII gram indexes need LIKE
        // even when its range is equivalent: a preceding IN can exhaust the scan-key budget
        // before reaching this column.
        if (predicate instanceof Like && exact && !result.isOverflow() && slot.getDataType().isVarcharType()
                && !table.isUniqKeyMergeOnWrite()
                && !needsLikeForIndex(table, slot.getOriginalColumn().get())) {
            return ExpressionUtils.and(ge, lt);
        }
        return ExpressionUtils.and(predicate, ge, lt);
    }

    private static boolean needsLikeForIndex(OlapTable table, Column column) {
        // Stream snapshots scan the base tablets, but the wrapper has no local index list.
        OlapTable source = table instanceof OlapTableWrapper ? ((OlapTableWrapper) table).getOriginTable() : table;
        return source.hasIndexOfType(IndexType.NGRAM_BF) || source.mayHaveGramIndex(column);
    }

    private static boolean isSeekKey(SlotReference slot, PhysicalOlapScan scan, Set<Expression> conjuncts) {
        if (!slot.getOriginalColumn().isPresent() || !(slot.getDataType().isVarcharType()
                || slot.getDataType().isCharType())) {
            return false;
        }
        Column target = slot.getOriginalColumn().get();
        for (Column key : scan.getTable().getSchemaByIndexId(scan.getSelectedIndexId(), true)) {
            if (!key.isKey()) {
                return false;
            }
            if (key.getName().equals(target.getName())) {
                return key.getDataType() == PrimitiveType.VARCHAR || key.getDataType() == PrimitiveType.CHAR;
            }
            // A preceding CHAR can decode only up to its first NUL, breaking the ordering of
            // subsequent keys. Other preceding columns must have point constraints for a seek.
            if (key.getDataType() == PrimitiveType.CHAR || !hasPointConstraint(key, conjuncts)) {
                return false;
            }
        }
        return false;
    }

    private static boolean hasPointConstraint(Column key, Set<Expression> conjuncts) {
        for (Expression conjunct : conjuncts) {
            if ((conjunct instanceof EqualTo && conjunct.child(1) instanceof Literal)
                    || (conjunct instanceof InPredicate && ((InPredicate) conjunct).isLiteralChildren())) {
                if (conjunct.child(0) instanceof SlotReference && ((SlotReference) conjunct.child(0))
                        .getOriginalColumn().map(Column::getName).filter(key.getName()::equals).isPresent()) {
                    return true;
                }
            }
        }
        return false;
    }
}

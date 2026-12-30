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

package org.apache.doris.regression.paimon

import static org.apache.doris.regression.stateful.HistoryRunner.*

/** JSON slots follow creation order. Physical reordering must never move a value to another field. */
class PaimonSchema {
    static final Map ALIASES = [add: 'addColumn', drop: 'dropColumn', rename: 'renameColumn', widen: 'modifyColumnType']
    static final List CHANGES = ALIASES.values().toList() +
            ['reorderColumn', 'addNestedField', 'dropNestedField', 'renameNestedField']
    static final List OPTIONS = ['operations', 'executors', 'types', 'minColumns', 'maxColumns',
                                 'reuseDroppedColumnNameRatio', 'defaultValueRatio', 'nullableRatio']
    static final List TYPES = ['TINYINT', 'SMALLINT', 'INT', 'BIGINT']
    static final Map LIMITS = [TINYINT: [Byte.MIN_VALUE, Byte.MAX_VALUE],
            SMALLINT: [Short.MIN_VALUE, Short.MAX_VALUE], INT: [Integer.MIN_VALUE, Integer.MAX_VALUE],
            BIGINT: [Long.MIN_VALUE, Long.MAX_VALUE]]
    private static final List EXECUTORS = ['spark', 'doris']
    private static final List NESTED = ['addNestedField', 'dropNestedField', 'renameNestedField']

    final List<String> order = ['id', 'v', 'n', 'pt']
    final List<String> slots = new ArrayList(order)
    final Map types = slots.collectEntries { [(it): 'INT'] }
    final Map defaults = [:]
    final Map identities = [id: 0, v: 1, n: 2, pt: 3]
    private int nextId = 4
    private final Set dropped = [] as Set

    static void validateOptions(Map options) {
        [operations: CHANGES, executors: EXECUTORS, types: TYPES + 'STRUCT'].each { key, names ->
            if (options.containsKey(key)) {
                require(options[key] instanceof Map, "Expected weights for $key")
                validateWeights(options[key], names)
            }
        }
        def min = options.getOrDefault('minColumns', 4)
        def max = options.getOrDefault('maxColumns', 12)
        require(integer(min) && integer(max) && min >= 4 && min <= max && max <= 32, 'Expected 4..32 columns')
        ['defaultValueRatio', 'reuseDroppedColumnNameRatio', 'nullableRatio'].each {
            def p = options.getOrDefault(it, 0)
            require(p instanceof Number && p >= 0 && p <= 1, "Invalid $it")
        }
    }

    private List extras() { slots.drop(4).findAll { !it.contains('.') } }

    private List children() { slots.findAll { it.startsWith('payload.') } }

    private List widenable() { ([slots[1]] + extras()).findAll { types[it] != 'BIGINT' } }

    private List addTypes(Map options) {
        (TYPES + 'STRUCT').findAll { (!options.types || options.types[it]) &&
                (it != 'STRUCT' || (!order.contains('payload') && (!options.executors || options.executors.spark))) }
    }

    List choices(Map opts) {
        CHANGES.findAll { kind ->
            if (opts.operations && !opts.operations[kind]) {
                return false
            }
            switch (kind) {
                case 'addColumn': return order.size() < opts.getOrDefault('maxColumns', 12) && addTypes(opts)
                case 'dropColumn': return order.size() > opts.getOrDefault('minColumns', 4)
                case 'modifyColumnType': return widenable()
                case 'renameColumn':
                case 'reorderColumn': return true
                default: return (!opts.executors || opts.executors.spark) && order.contains('payload') &&
                        (kind == 'addNestedField' ? children().size() < 8 : children().size() > 1)
            }
        }
    }

    private String fresh(String prefix) {
        int index = 1
        while (prefix + index in slots || prefix + index in dropped) { index++ }
        prefix + index
    }

    Map generate(Random rng, Map opts) {
        def pick = { List list -> list[rng.nextInt(list.size())] }
        def draw = { List list, Map weights -> weights ? choose(rng, list, weights) : pick(list) }
        String kind = draw(choices(opts), opts.operations)
        Map change = [change: kind]
        if (kind == 'addColumn') {
            change.type = draw(addTypes(opts), opts.types)
            change.column = change.type == 'STRUCT' ? 'payload' :
                    dropped && rng.nextDouble() < opts.getOrDefault('reuseDroppedColumnNameRatio', 0.5) ?
                            pick(dropped.toList()) : fresh('c')
        }
        change.executor = kind in NESTED || change.type == 'STRUCT' ? 'spark' : draw(EXECUTORS, opts.executors)
        switch (kind) {
            case 'addColumn':
                if (change.executor == 'doris') {
                    if (rng.nextDouble() < opts.getOrDefault('defaultValueRatio', 0)) {
                        change.defaultValue = pick([-1, 0, 7])
                    }
                    if (opts.containsKey('nullableRatio') && rng.nextDouble() >= opts.nullableRatio) {
                        change.nullable = false
                    }
                }
                break
            case 'dropColumn': change.column = pick(order - ['id', 'n', 'pt', slots[1]]); break
            case 'modifyColumnType':
                change.column = pick(widenable())
                change.type = pick(TYPES.drop(TYPES.indexOf(types[change.column]) + 1))
                break
            case 'renameColumn':
                change.column = pick([slots[1]] + extras())
                change.to = change.column == slots[1] ? (slots[1] == 'v' ? 'amount' : 'v') : fresh('c')
                break
            case 'reorderColumn':
                change.column = pick(order - ['id', 'pt', 'payload'])
                change.after = pick(order - [change.column, order[order.indexOf(change.column) - 1]])
                break
            case 'addNestedField': change.column = fresh('payload.f'); break
            case 'dropNestedField': change.column = pick(children().drop(1)); break
            case 'renameNestedField':
                change.column = pick(children().drop(1))
                change.to = fresh('payload.f')
                break
        }
        change
    }

    Map change(Map step) {
        if (step.op == 'schemaEvolution') {
            return step
        }
        Map result = [change: ALIASES[step.op], column: step.op in ['rename', 'widen'] ? slots[1] : 'extra',
                      executor: 'spark']
        if (step.op == 'add') { result.type = 'INT' }
        if (step.op == 'widen') { result.type = 'BIGINT' }
        if (step.op == 'rename') { result.to = 'amount' }
        result
    }

    private static boolean validName(def name, boolean nested) {
        name instanceof String && (nested ? name ==~ /payload\.f[0-9]{1,4}/ : name ==~ /extra|c[0-9]{1,4}/)
    }

    static boolean fits(def value, String type) {
        integer(value) && value >= LIMITS[type][0] && value <= LIMITS[type][1]
    }

    private List moved(Map c) {
        List result = order - c.column
        result.add(result.indexOf(c.after) + 1, c.column)
        result
    }

    void apply(Map step, List rows) {
        Map c = change(step)
        boolean nested = c.change in NESTED
        boolean struct = c.type == 'STRUCT'
        require(c.change in CHANGES && c.executor in EXECUTORS &&
                (!(nested || struct) || c.executor == 'spark'), 'Invalid change or executor')
        def keys = ['op', 'query', 'change', 'column', 'executor']
        def name = c.column
        switch (c.change) {
            case 'addColumn':
            case 'addNestedField':
                fields(c, keys + (nested ? [] : ['type', 'defaultValue', 'nullable']))
                require(!slots.contains(name) && (struct ? name == 'payload' && !order.contains(name) :
                        validName(name, nested)), 'Invalid or duplicate column')
                require(nested ? order.contains('payload') && children().size() < 8 :
                        order.size() < 32 && (struct || c.type in TYPES), 'Invalid column type or size')
                if (c.containsKey('defaultValue')) {
                    require(c.executor == 'doris' && fits(c.defaultValue, c.type), 'Invalid column default')
                }
                if (c.containsKey('nullable')) {
                    require(c.executor == 'doris' && c.nullable instanceof Boolean, 'Invalid nullability')
                    if (!c.nullable) { return }
                }
                if (c.containsKey('defaultValue')) { defaults[name] = c.defaultValue }
                if (!nested) { order.add(name) }
                dropped.remove(name)
                if (struct) { identities.payload = nextId++ }
                String slot = struct ? 'payload.keep' : name
                identities[slot] = nextId++
                slots.add(slot)
                types[slot] = struct || nested ? 'INT' : c.type
                // Defaults apply on subsequent writes. They do not backfill older files.
                rows.each { it.add(null) }
                break
            case 'dropColumn':
            case 'dropNestedField':
                fields(c, keys)
                require(nested ? name in children().drop(1) : name in extras() ||
                        (name == 'payload' && name in order), 'Cannot drop column')
                if (!nested) { order.remove(name) }
                if (name == 'payload') { identities.remove(name) }
                if (name in extras()) { dropped.add(name) }
                (name == 'payload' ? children() : [name]).each { field ->
                    int index = slots.indexOf(field)
                    rows.each { it.remove(index) }
                    identities.remove(field)
                    types.remove(field)
                    slots.remove(index)
                    defaults.remove(field)
                }
                break
            case 'renameColumn':
            case 'renameNestedField':
                fields(c, keys + 'to')
                require(!slots.contains(c.to) && (name == slots[1] && !nested ? c.to in ['v', 'amount'] :
                        name in (nested ? children().drop(1) : extras()) && validName(c.to, nested)), 'Invalid rename')
                if (!nested) { order[order.indexOf(name)] = c.to }
                slots[slots.indexOf(name)] = c.to
                types[c.to] = types.remove(name)
                identities[c.to] = identities.remove(name)
                if (defaults.containsKey(name)) { defaults[c.to] = defaults.remove(name) }
                dropped.remove(c.to)
                break
            case 'modifyColumnType':
                fields(c, keys + 'type')
                require(name in widenable() && TYPES.indexOf(c.type) > TYPES.indexOf(types[name]), 'Invalid widening')
                types[name] = c.type
                break
            case 'reorderColumn':
                fields(c, keys + 'after')
                require(name in order && !(name in ['id', 'pt', 'payload']) && c.after in order && name != c.after &&
                        moved(c) != order, 'Invalid reorder')
                def next = moved(c)
                order.clear()
                order.addAll(next)
                break
        }
    }

    // Keep observed field IDs outside the model. A name can be reused, a dropped field ID cannot.
    void checkFields(List fields, Map observed) {
        assert fields*.name == order
        def check = { name, field ->
            int identity = identities[name]
            if (!observed.containsKey(identity)) {
                assert !observed.containsValue(field.id)
                observed[identity] = field.id
            }
            assert observed[identity] == field.id
            if (name != 'payload') {
                assert field.type.replace(' NOT NULL', '') == types[name]
                assert field.defaultValue?.toString() == defaults[name]?.toString()
            }
        }
        fields.each { field ->
            check(field.name, field)
            if (field.name == 'payload') {
                assert field.type.type == 'ROW'
                assert field.type.fields.collect { 'payload.' + it.name } == children()
                field.type.fields.each { child -> check('payload.' + child.name, child) }
            }
        }
    }

    String ddl(Map c) {
        boolean spark = c.executor == 'spark'
        switch (c.change) {
            case 'addColumn':
                String type = c.type == 'STRUCT' ? 'STRUCT<keep:INT>' : c.type
                String suffix = c.defaultValue == null ? '' : " DEFAULT '${c.defaultValue}'"
                String nullability = spark ? '' : c.nullable == false ? ' NOT NULL' : ' NULL'
                return "ADD COLUMN ${c.column} $type$nullability$suffix"
            case 'addNestedField': return "ADD COLUMN ${c.column} INT"
            case 'dropColumn':
            case 'dropNestedField': return "DROP COLUMN ${c.column}"
            case 'renameColumn':
            case 'renameNestedField': return "RENAME COLUMN ${c.column} ${spark ? 'TO ' : ''}${c.to.tokenize('.').last()}"
            case 'modifyColumnType':
            case 'reorderColumn':
                if (spark) {
                    return "ALTER COLUMN ${c.column} " + (c.after ? "AFTER ${c.after}" : "TYPE ${c.type}")
                }
                // ORDER BY moves the first field onto itself when only later columns change.
                // MODIFY moves just the selected field and must preserve its default.
                String definition = "MODIFY COLUMN ${c.column} ${c.type ?: types[c.column]} NULL"
                if (defaults.containsKey(c.column)) { definition += " DEFAULT '${defaults[c.column]}'" }
                return definition + (c.after ? " AFTER ${c.after}" : "")
        }
    }

    String projection(boolean spark) {
        slots.collect { !spark && it.contains('.') ? "struct_element(payload,'${it.split(/\./)[1]}')" : it }.join(',')
    }

    List writeColumns(boolean partition) {
        (slots.collect { it.tokenize('.')[0] }.unique()) - (partition ? ['pt'] : [])
    }

    String values(List row, List columns) {
        def literal = { String name ->
            def value = row[slots.indexOf(name)]
            value == null ? 'NULL' : value.toString()
        }
        def values = columns.collect { col ->
            if (col != 'payload') { return literal(col) }
            def args = children().collect { "'${it.tokenize('.')[1]}',CAST(${literal(it)} AS INT)" }
            "named_struct(${args.join(',')})"
        }
        "(${values.join(',')})"
    }
}

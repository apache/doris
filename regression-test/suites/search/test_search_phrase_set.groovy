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

// Unscored, an OR or an AND of SEARCH clauses reads each clause only on the rows still undecided,
// and phrases of one field under an OR that share words run as one phrase set, which reads each
// word once. The rows and scores in the .out file are those of a build without either: each query
// must return them unchanged. The SNII tables keep running each phrase on its own, and score()
// queries keep their scorers.
suite("test_search_phrase_set") {
    // Fuzzy session settings could otherwise store the variant's paths without an index.
    sql "set enable_match_without_inverted_index = false"
    sql "set debug_variant_enable_typed_paths_to_sparse = false"
    sql "set debug_variant_enable_doc_mode = false"
    def formats = ["V2", "SNII"]
    def textIndex = 'USING INVERTED PROPERTIES("parser" = "unicode", "lower_case" = "true", "support_phrase" = "true")'
    formats.each { fmt ->
        def table = "test_search_phrase_set_${fmt.toLowerCase()}"
        sql "DROP TABLE IF EXISTS ${table}"
        sql """
            CREATE TABLE ${table} (
                id INT,
                account INT,
                title TEXT,
                skill TEXT,
                work VARIANT<PROPERTIES("variant_max_subcolumns_count" = "2048")>,
                INDEX idx_account (account) USING INVERTED,
                INDEX idx_title (title) ${textIndex},
                INDEX idx_skill (skill) ${textIndex},
                INDEX idx_work (work) ${textIndex}
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 2
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1",
                "inverted_index_storage_format" = "${fmt}"
            )
        """
        // Titles and descriptions built from a few HR words, so the words of a phrase often meet
        // without forming it; a rare "hr recruiter" title, so the common "hr" seeks to its rows;
        // NULL titles and descriptions on every 17th row. Two loads, so each tablet has two
        // segments.
        [[0, 300], [300, 300]].each { range ->
            sql """
                INSERT INTO ${table}
                SELECT number + ${range[0]},
                       if(abs(murmur_hash3_32(concat('account-', number + ${range[0]}))) % 10 = 0, 7,
                          number % 20 + 100),
                       if(number % 17 = 0, NULL, if(number % 41 = 0, 'hr recruiter', concat_ws(' ',
                           element_at(['', 'senior', 'junior', 'lead'], number % 4 + 1),
                           element_at(['hr', 'human resources', 'human resource', 'payroll', 'hr co',
                                       'hr hr'], number % 6 + 1),
                           element_at(['coordinator', 'intern', 'ordinator', 'manager', 'coordinator intern',
                                       'intern hr'],
                                      abs(murmur_hash3_32(concat('title-', number + ${range[0]}))) % 6 + 1)))),
                       element_at(['employee relations', 'payroll', 'relations employee', 'hiring'],
                                  number % 4 + 1),
                       if(number % 17 = 0, NULL, parse_to_variant(concat('{"work_description":"',
                           array_join(array_map(x -> element_at(['hr', 'intern', 'coordinator', 'human',
                               'resources', 'the', 'of', 'payroll', 'co', 'ordinator'],
                               abs(murmur_hash3_32(concat(number + ${range[0]}, '-', x))) % 10 + 1),
                               array_range(12)), ' '),
                           '"}')))
                FROM numbers("number" = "${range[1]}")
            """
        }
    }
    sql "sync"
    // Each query below repeats a DSL of the one before it; cached, it would not run the phrases.
    sql "set enable_inverted_index_query_cache = false"

    def titles = '(title:"hr intern" OR title:"hr coordinator" OR title:"human resources coordinator" ' +
            'OR title:"hr co ordinator" OR title:"not present here")'
    def dsls = [
        // phrases only, one with a word no row holds
        titles,
        // a term among the phrases
        'title:"hr intern" OR title:payroll OR title:"human resource coordinator"',
        // two fields, a set each
        'title:"hr intern" OR skill:"employee relations" OR title:"intern hr" OR skill:"relations employee"',
        // a set under an AND and under a NOT
        "skill:payroll AND ${titles}",
        "NOT ${titles}",
        'skill:hiring AND NOT (title:"hr intern" OR title:"intern hr")',
        // a rare word beside a common one
        'title:"hr recruiter" OR title:"senior hr"',
        // a repeated word, and the same phrase twice
        'title:"hr hr" OR title:"coordinator intern" OR title:"hr hr"',
        // a variant subcolumn, alone and beside a text field
        'work.work_description:"hr intern" OR work.work_description:"human resources" OR ' +
            'work.work_description:"co ordinator"',
        '(title:"hr intern" OR title:"hr coordinator") AND ' +
            '(work.work_description:"hr intern" OR work.work_description:"payroll co")',
        // an ANY of terms among the phrases
        'title:ANY(payroll manager) OR title:"hr intern" OR title:"human resources coordinator"',
        // a wildcard under an OR and under an AND with phrases
        'title:coord* OR title:"hr intern" OR title:"intern hr"',
        'title:sen* AND (title:"hr intern" OR title:"intern hr")',
        // a phrase of a nullable variant subcolumn beside a term of another field
        'work.work_description:"hr intern" OR skill:hiring',
        // an AND of two ORs, and the same under a NOT
        '(title:"hr intern" OR title:"intern hr") AND (skill:payroll OR skill:hiring)',
        'NOT (skill:payroll AND (title:"hr intern" OR title:"intern hr"))',
        // a clause no row matches under an AND
        'skill:payroll AND title:"not present here" AND (title:"hr intern" OR title:"intern hr")',
    ]
    def modes = [lucene: '{"mode":"lucene"}', standard: '{"mode":"standard"}']

    formats.each { fmt ->
        def table = "test_search_phrase_set_${fmt.toLowerCase()}"
        // The ids a filter keeps, in order on one line.
        def rows = { where ->
            "SELECT count(*), group_concat(cast(id AS STRING) ORDER BY id) FROM ${table} WHERE ${where}"
        }
        dsls.eachWithIndex { dsl, i ->
            modes.each { modeName, mode ->
                def search = "search('${dsl}', '${mode}')"
                def tag = "${fmt.toLowerCase()}_${modeName}_${i}"
                "qt_${tag}_rows"(rows(search))
                "qt_${tag}_count"("SELECT count(*) FROM ${table} WHERE ${search}")
                // Within the rows an inverted index on account keeps, and those a key range keeps.
                "qt_${tag}_account"(rows("account = 7 AND ${search}"))
                "qt_${tag}_range"(rows("id < 90 AND ${search}"))
            }
        }

        // An OR that two of its phrases must match keeps each phrase on its own.
        "qt_${fmt.toLowerCase()}_two_should"(rows("""
            search('title:"hr intern" OR title:"intern hr" OR title:"coordinator intern"',
                   '{"mode":"lucene","minimum_should_match":2}')"""))

        // An AND asked to match a SHOULD clause has none, and matches no row.
        "qt_${fmt.toLowerCase()}_and_min_should"(rows("""
            search('title:sen* AND (title:"hr intern" OR title:"intern hr")',
                   '{"mode":"lucene","minimum_should_match":1}')"""))

        // The rows of MATCH_PHRASE.
        "qt_${fmt.toLowerCase()}_match_phrase"(rows("""
            title MATCH_PHRASE 'hr intern' OR title MATCH_PHRASE 'hr coordinator'
               OR title MATCH_PHRASE 'human resources coordinator' OR title MATCH_PHRASE 'hr co ordinator'"""))

        // Scored, each phrase runs on its own.
        [0, 3].each { i ->
            "order_qt_${fmt.toLowerCase()}_scores_${i}"("""
                SELECT id, ROUND(score(), 4) AS s FROM ${table} WHERE search('${dsls[i]}')
                ORDER BY score() DESC, id LIMIT 10""")
        }

        // A regular expression the index rejects fails the query, also where the clauses before
        // it decide every row, or every row the scan keeps, before it is read.
        ['title:*', 'title:hr', 'title:"hr intern"'].each { first ->
            modes.each { modeName, mode ->
                ["", "id < 90 AND "].each { filter ->
                    test {
                        sql """SELECT count(*) FROM ${table}
                               WHERE ${filter}search('${first} OR title:/a{51}/', '${mode}')"""
                        exception "bounded repetition exceeds 50"
                    }
                }
            }
        }
    }

    // Rows holding one word over a hundred times, around a phrase early or late in the row: an
    // exact phrase reads such a word's positions only as far as it looks, sharing what it read
    // with the other phrases, over postings spanning several blocks.
    formats.each { fmt ->
        def table = "test_search_phrase_set_long_${fmt.toLowerCase()}"
        sql "DROP TABLE IF EXISTS ${table}"
        sql """
            CREATE TABLE ${table} (
                id INT,
                body TEXT,
                INDEX idx_body (body) ${textIndex}
            ) ENGINE=OLAP
            DUPLICATE KEY(id)
            DISTRIBUTED BY HASH(id) BUCKETS 1
            PROPERTIES (
                "replication_allocation" = "tag.location.default: 1",
                "inverted_index_storage_format" = "${fmt}"
            )
        """
        sql """
            INSERT INTO ${table}
            SELECT number,
                   concat(repeat('anchor ', number * 7 % 90),
                          if(number % 3 = 0, 'marker tail ', 'tail marker '),
                          repeat('anchor ', number * 13 % 70),
                          if(number % 5 = 0, 'anchor marker', 'tail'))
            FROM numbers("number" = "1000")
        """
        sql "sync"
        def rows = { where ->
            "SELECT count(*), group_concat(cast(id AS STRING) ORDER BY id) FROM ${table} WHERE ${where}"
        }
        [
            'body:"anchor marker" OR body:"marker tail"',
            'body:"tail anchor" OR body:"marker anchor" OR body:"anchor tail"',
            'body:"marker tail" OR body:"anchor anchor marker"',
        ].eachWithIndex { dsl, i ->
            modes.each { modeName, mode ->
                def search = "search('${dsl}', '${mode}')"
                def tag = "${fmt.toLowerCase()}_long_${modeName}_${i}"
                "qt_${tag}_rows"(rows(search))
                "qt_${tag}_range"(rows("id < 300 AND ${search}"))
            }
        }
    }
}

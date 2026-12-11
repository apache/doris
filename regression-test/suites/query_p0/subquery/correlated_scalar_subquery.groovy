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

suite("correlated_scalar_subquery") {
    sql """
        drop table if exists correlated_scalar_t1;
    """
    sql """
        drop table if exists correlated_scalar_t2;
    """

    sql """
        drop table if exists correlated_scalar_t3;
    """

    sql """
        create table correlated_scalar_t1
                (c1 bigint, c2 bigint)
                ENGINE=OLAP
        DUPLICATE KEY(c1, c2)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(c1) BUCKETS 1
        PROPERTIES (
        "replication_num" = "1"
        );
    """
    sql """
        create table correlated_scalar_t2
                (c1 bigint, c2 bigint)
                ENGINE=OLAP
        DUPLICATE KEY(c1, c2)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(c1) BUCKETS 1
        PROPERTIES (
        "replication_num" = "1"
        );
    """

    sql """
        create table correlated_scalar_t3
                (c1 bigint, c2 bigint)
                ENGINE=OLAP
        DUPLICATE KEY(c1, c2)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(c1) BUCKETS 1
        PROPERTIES (
        "replication_num" = "1"
        );
    """

    sql """
        insert into correlated_scalar_t1 values (1,null),(null,1),(1,2), (null,2),(1,3), (2,4), (2,5), (3,3), (3,4), (20,2), (22,3), (24,4),(null,null);
    """
    sql """
        insert into correlated_scalar_t2 values (1,null),(null,1),(1,4), (1,2), (null,3), (2,4), (3,7), (3,9),(null,null),(5,1);
    """
    sql """
        insert into correlated_scalar_t3 values (1,null),(null,1),(1,9), (1,8), (null,7), (2,6), (3,7), (3,9),(null,null),(5,1);
    """

    qt_select_where1 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 and correlated_scalar_t2.c2 < 4) order by c1;"""
    qt_select_where2 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select any_value(c1) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 and correlated_scalar_t2.c2 < 4) order by c1;"""
    qt_select_where3 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select e1 from (select 1 k1) as t lateral view explode_numbers(5) tmp1 as e1 where correlated_scalar_t1.c1 = e1 and correlated_scalar_t1.c2 = e1 order by e1) order by c1;"""
    qt_select_where4 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select col from (select c1 col from correlated_scalar_t2 group by c1 ) tt where correlated_scalar_t1.c1 = tt.col) order by c1;"""
    qt_select_where5 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select col from (select max(c1) over() col from correlated_scalar_t2 ) tt where correlated_scalar_t1.c1 = tt.col) order by c1;"""
    qt_select_where6 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select min(correlated_scalar_t2.c1)  from correlated_scalar_t2 join correlated_scalar_t3 on correlated_scalar_t2.c1 = correlated_scalar_t3.c2 where correlated_scalar_t2.c2 = correlated_scalar_t1.c1) order by c1;"""
    qt_select_where7 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select x from (select count(c1)x from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 order by count(c1))tt) order by c1;"""
    qt_select_where8 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(col) from (select c1 col from correlated_scalar_t2 group by c1 ) tt where correlated_scalar_t1.c1 = tt.col) order by c1;"""
    qt_select_where9 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(col) from (select max(c1) over() col from correlated_scalar_t2) tt where correlated_scalar_t1.c1 = tt.col) order by c1;"""
    qt_select_where10 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(correlated_scalar_t2.c1)  from correlated_scalar_t2 join correlated_scalar_t3 on correlated_scalar_t2.c1 = correlated_scalar_t3.c2 where correlated_scalar_t2.c2 = correlated_scalar_t1.c1) order by c1;"""
    qt_select_where11 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(c1) from correlated_scalar_t2 having correlated_scalar_t1.c1 = count(c1)) order by c1;"""

    qt_select_project1 """select c1, sum((select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 and correlated_scalar_t2.c2 > 7)) from correlated_scalar_t1 group by c1 order by c1;"""
    qt_select_project2 """select c1, sum((select any_value(c1) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 and correlated_scalar_t2.c2 > 7)) from correlated_scalar_t1 group by c1 order by c1;"""
    qt_select_project3 """WITH base AS 
                                (SELECT c1
                                FROM correlated_scalar_t1
                                WHERE c1 IN 
                                    (SELECT DISTINCT c2
                                    FROM correlated_scalar_t2 ) )
                            SELECT 
                                (SELECT c1 + (0)
                                FROM correlated_scalar_t1 t1
                                WHERE t1.c1 = base.c1 and t1.c2 > 4) AS final_value
                            FROM base order by 1; 
                            """
    qt_select_join1 """select correlated_scalar_t1.* from correlated_scalar_t1 join correlated_scalar_t2 on correlated_scalar_t1.c1 = correlated_scalar_t2.c2 and correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 and correlated_scalar_t2.c2 > 7);"""
    qt_select_join2 """select correlated_scalar_t1.* from correlated_scalar_t1 join correlated_scalar_t2 on correlated_scalar_t1.c1 = correlated_scalar_t2.c2 and correlated_scalar_t1.c2 > (select any_value(c1) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 and correlated_scalar_t2.c2 > 7);"""

    qt_select_having1 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select correlated_scalar_t2.c1 from correlated_scalar_t2  where correlated_scalar_t2.c2 < 4 having correlated_scalar_t1.c1 = correlated_scalar_t2.c1);"""  
    qt_select_having2 """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select min(correlated_scalar_t2.c1) from correlated_scalar_t2 where correlated_scalar_t2.c2 < 4 having correlated_scalar_t1.c1 = min(correlated_scalar_t2.c1));"""
    // Unlike ANY_VALUE of a fixed equality-domain key, this aggregate can choose
    // among different c1 values. Its HAVING predicate cannot share that choice.
    test {
        sql """select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 >
            (select any_value(correlated_scalar_t2.c1) from correlated_scalar_t2
             where correlated_scalar_t2.c2 < 4 having correlated_scalar_t1.c1 = any_value(correlated_scalar_t2.c1))"""
        exception "Unsupported correlated subquery with grouping and/or aggregation"
    }

    explain {
        sql("""select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 limit 1);""")
        notContains("assert_true");
    }
    
    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1);
        """
        exception "correlate scalar subquery must return only 1 row"
    }

    test {
        sql """
              select c1, sum((select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1)) from correlated_scalar_t1 group by c1 order by c1;
        """
        exception "correlate scalar subquery must return only 1 row"
    }

    test {
        sql """
              select correlated_scalar_t1.* from correlated_scalar_t1 join correlated_scalar_t2 on correlated_scalar_t1.c1 = correlated_scalar_t2.c2 and correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1);
        """
        exception "correlate scalar subquery must return only 1 row"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 limit 2);
        """
        exception "limit is not supported in correlated subquery"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c2 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 order by c2 limit 1);
        """
        exception "limit is not supported in correlated subquery"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c2 + 1 from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 order by c2 limit 1);
        """
        exception "limit is not supported in correlated subquery"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select e1 from (select k1 from (select 1 k1 ) as t where correlated_scalar_t1.c1 = k1 ) tt lateral view explode_numbers(5) tmp1 as e1 order by e1);
        """
        exception "access outer query's column before lateral view is not supported"
    }

    // a generator of a lateral view which reads the outer column: the generator of the lateral view of
    // an outer row explodes the arrays of the rows of the domain of that row, while the rewrite of the
    // subquery moves the predicate of the outer row into the join and evaluates the nodes below it
    // once, where the outer column has no row to read
    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select e1 from correlated_scalar_t2 lateral view explode(array(correlated_scalar_t1.c1)) tmp1 as e1);
        """
        exception "access outer query's column in lateral view is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select e1 from (select 1 k1) as t lateral view explode_numbers(5) tmp1 as e1 where correlated_scalar_t1.c1 = e1 having correlated_scalar_t1.c2 = e1 order by e1);
        """
        exception "access outer query's column in two places is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select e1 from (select 1 k1) as t lateral view explode_numbers(5) tmp1 as e1 where correlated_scalar_t1.c1 = e1 or correlated_scalar_t1.c2 = e1 order by e1);
        """
        exception "Unsupported correlated subquery with correlated predicate"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select correlated_scalar_t1.c1 from correlated_scalar_t2);
        """
        exception "access outer query's column in project is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select max(c1) over() from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 order by c1);
        """
        exception "access outer query's column before window function is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select max(correlated_scalar_t1.c1) over() from correlated_scalar_t2 order by c1);
        """
        exception "access outer query's column in project is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select min(correlated_scalar_t2.c1)  from correlated_scalar_t2 join (select correlated_scalar_t3.c1 from correlated_scalar_t3 where correlated_scalar_t1.c1 = correlated_scalar_t3.c2 ) tt on correlated_scalar_t2.c2 > tt.c1);
        """
        exception "access outer query's column before join is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select correlated_scalar_t2.c1 from correlated_scalar_t2 join correlated_scalar_t3 on correlated_scalar_t1.c1 = correlated_scalar_t3.c2 );
        """
        exception "Unsupported correlated subquery with correlated slot in join conjuncts"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c1 from correlated_scalar_t2 order by correlated_scalar_t1.c1);
        """
        exception "Unknown column"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select c1 from (select c1 from correlated_scalar_t2 order by correlated_scalar_t1.c1)tt );
        """
        exception "Unknown column"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(c1) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 group by c2);
        """
        exception "correlate scalar subquery must return only 1 row"
    }

    qt_select_having_over_count """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(c1) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1 having count(c1) > 10);
    """

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(correlated_scalar_t1.c1) from correlated_scalar_t2);
        """
        exception "access outer query's column in aggregate is not supported"
    }

    test {
        sql """
              select c1 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(col) from (select max(c1) col from correlated_scalar_t2 where correlated_scalar_t1.c1 = c1) tt );
        """
        exception "access outer query's column before two agg nodes is not supported"
    }

    test {
        sql """
              select * from correlated_scalar_t1 where correlated_scalar_t1.c1 = (select c2 from correlated_scalar_t2 where correlated_scalar_t1.c1 in (select c1 from correlated_scalar_t3));
        """
        exception "access outer query column"
    }

    test {
        sql """
              SELECT correlated_scalar_t1.c1 FROM correlated_scalar_t1 WHERE correlated_scalar_t1.c1 = (SELECT correlated_scalar_t1.c1);
        """
        exception "access outer query's column in project is not supported"
    }

    test {
        sql """
              SELECT o.c1,
                    (SELECT COUNT(*) FROM (
                        SELECT i.c1 AS x FROM correlated_scalar_t2 i WHERE i.c1 = o.c1
                        UNION ALL
                        SELECT i.c1 AS x FROM correlated_scalar_t2 i WHERE i.c1 = o.c1
                        ) u) AS c
                FROM correlated_scalar_t1 o;
        """
        exception "access outer query's column before set operation is not supported"
    }

    test {
        sql """
              SELECT o.c1,
                    (SELECT COUNT(*) FROM (
                        SELECT i.c1 AS x FROM correlated_scalar_t2 i WHERE i.c1 = o.c1
                        INTERSECT
                        SELECT i.c1 AS x FROM correlated_scalar_t2 i WHERE i.c1 = o.c1
                        ) u) AS c
                FROM correlated_scalar_t1 o;
        """
        exception "access outer query's column before set operation is not supported"
    }

    test {
        sql """
              SELECT o.c1,
                    (SELECT COUNT(*) FROM (
                        SELECT i.c1 AS x FROM correlated_scalar_t2 i WHERE i.c1 = o.c1
                        EXCEPT
                        SELECT i.c1 AS x FROM correlated_scalar_t2 i WHERE i.c1 = o.c1
                        ) u) AS c
                FROM correlated_scalar_t1 o;
        """
        exception "access outer query's column before set operation is not supported"
    }

    test {
        sql """
              SELECT c1 FROM correlated_scalar_t1 WHERE c1 IN (
                SELECT c1 FROM correlated_scalar_t2 WHERE correlated_scalar_t1.c2 = correlated_scalar_t2.c2
                UNION ALL
                SELECT c1 FROM correlated_scalar_t3
              );
        """
        exception "Unsupported correlated subquery with set operation"
    }

    test {
        sql """
              SELECT c1 FROM correlated_scalar_t1 WHERE c1 IN (
                SELECT c1 FROM correlated_scalar_t2 WHERE correlated_scalar_t1.c2 = correlated_scalar_t2.c2
                INTERSECT
                SELECT c1 FROM correlated_scalar_t3
              );
        """
        exception "Unsupported correlated subquery with set operation"
    }

    test {
        sql """
              SELECT c1 FROM correlated_scalar_t1 WHERE c1 IN (
                SELECT c1 FROM correlated_scalar_t2 WHERE correlated_scalar_t1.c2 = correlated_scalar_t2.c2
                EXCEPT
                SELECT c1 FROM correlated_scalar_t3
              );
        """
        exception "Unsupported correlated subquery with set operation"
    }

    test {
        sql """
              SELECT c1 FROM correlated_scalar_t1 WHERE EXISTS (
                SELECT c1 FROM correlated_scalar_t2 WHERE correlated_scalar_t1.c2 = correlated_scalar_t2.c2
                UNION ALL
                SELECT c1 FROM correlated_scalar_t3
              );
        """
        exception "Unsupported correlated subquery with set operation"
    }

    test {
        sql """
              SELECT c1 FROM correlated_scalar_t1 WHERE EXISTS (
                SELECT c1 FROM correlated_scalar_t2 WHERE correlated_scalar_t1.c2 = correlated_scalar_t2.c2
                INTERSECT
                SELECT c1 FROM correlated_scalar_t3
              );
        """
        exception "Unsupported correlated subquery with set operation"
    }

    test {
        sql """
              SELECT c1 FROM correlated_scalar_t1 WHERE EXISTS (
                SELECT c1 FROM correlated_scalar_t2 WHERE correlated_scalar_t1.c2 = correlated_scalar_t2.c2
                EXCEPT
                SELECT c1 FROM correlated_scalar_t3
              );
        """
        exception "Unsupported correlated subquery with set operation"
    }

    qt_select_agg_project1 """select c2 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select if(count(c1) = 0, 2, 100) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1) order by c2;"""
    qt_select_agg_project2 """select c2 from correlated_scalar_t1 where correlated_scalar_t1.c2 = (select if(sum(c1) is null, 2, 100) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1) order by c2;"""
    qt_select_2_aggs """select c2 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select count(c1) - min(c1) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1) order by c2;"""
    qt_select_3_aggs """select c2 from correlated_scalar_t1 where correlated_scalar_t1.c2 > (select if(sum(c1) is null, count(c1), max(c2)) from correlated_scalar_t2 where correlated_scalar_t1.c1 = correlated_scalar_t2.c1) order by c2;"""

    // EXISTS over a top-level scalar aggregate wraps a set operation:
    // hasTopLevelScalarAgg() in SubExprAnalyzer folds EXISTS to TRUE and
    // NOT EXISTS to FALSE before checkNoCorrelatedSlotsUnderSetOp() runs,
    // because a scalar aggregate (no GROUP BY) always returns one row.
    qt_exists_over_scalar_agg_union """
        SELECT EXISTS (
            SELECT COUNT(*) FROM (
                SELECT c1 FROM correlated_scalar_t1
                UNION ALL
                SELECT c1 FROM correlated_scalar_t2
            ) u
        ) AS result
    """
    qt_not_exists_over_scalar_agg_union """
        SELECT NOT EXISTS (
            SELECT COUNT(*) FROM (
                SELECT c1 FROM correlated_scalar_t1
                UNION ALL
                SELECT c1 FROM correlated_scalar_t2
            ) u
        ) AS result
    """
    // Correlated EXISTS over scalar agg + UNION: the outer query references
    // are inside the UNION branches, but the aggregate still guarantees one
    // row.  This shape must not throw "Unsupported correlated subquery with
    // set operation" — the scalar aggregate fold happens first.
    qt_exists_correlated_scalar_agg_union """
        SELECT c1 FROM correlated_scalar_t1 t1 WHERE EXISTS (
            SELECT COUNT(*) FROM (
                SELECT c1 FROM correlated_scalar_t2 t2 WHERE t1.c1 = t2.c1
                UNION ALL
                SELECT c1 FROM correlated_scalar_t3 t3 WHERE t1.c1 = t3.c1
            ) u
        ) ORDER BY c1
    """

    // EXISTS over a scalar aggregate with ORDER BY wrapper — the sort cannot
    // change EXISTS semantics and hasTopLevelScalarAgg() must see through it.
    // This shape must not throw "Unsupported correlated subquery with set
    // operation" or "Unsupported correlated subquery with a LIMIT clause".
    // Non-correlated variant: EXISTS (SELECT COUNT(*) FROM (... UNION ...) u ORDER BY 1)
    qt_exists_over_scalar_agg_union_orderby """
        SELECT EXISTS (
            SELECT COUNT(*) FROM (
                SELECT c1 FROM correlated_scalar_t1
                UNION ALL
                SELECT c1 FROM correlated_scalar_t2
            ) u ORDER BY 1
        ) AS result
    """
    qt_not_exists_over_scalar_agg_union_orderby """
        SELECT NOT EXISTS (
            SELECT COUNT(*) FROM (
                SELECT c1 FROM correlated_scalar_t1
                UNION ALL
                SELECT c1 FROM correlated_scalar_t2
            ) u ORDER BY 1
        ) AS result
    """
    // Correlated variant: ORDER BY over correlated scalar-agg + UNION.
    qt_exists_correlated_scalar_agg_union_orderby """
        SELECT c1 FROM correlated_scalar_t1 t1 WHERE EXISTS (
            SELECT COUNT(*) FROM (
                SELECT c1 FROM correlated_scalar_t2 t2 WHERE t1.c1 = t2.c1
                UNION ALL
                SELECT c1 FROM correlated_scalar_t3 t3 WHERE t1.c1 = t3.c1
            ) u ORDER BY 1
        ) ORDER BY c1
    """

    // EXISTS over a scalar aggregate wrapped in a derived-table alias:
    //   WHERE EXISTS (SELECT * FROM (SELECT COUNT(*) FROM (<union>) u) a)
    // hasTopLevelScalarAgg() must see through LogicalSubQueryAlias to fold.
    qt_exists_correlated_scalar_agg_union_derived """
        SELECT c1 FROM correlated_scalar_t1 t1 WHERE EXISTS (
            SELECT * FROM (
                SELECT COUNT(*) FROM (
                    SELECT c1 FROM correlated_scalar_t2 t2 WHERE t1.c1 = t2.c1
                    UNION ALL
                    SELECT c1 FROM correlated_scalar_t3 t3 WHERE t1.c1 = t3.c1
                ) u
            ) a
        ) ORDER BY c1
    """
    qt_exists_scalar_agg_union_derived """
        SELECT EXISTS (
            SELECT * FROM (
                SELECT COUNT(*) FROM (
                    SELECT c1 FROM correlated_scalar_t1
                    UNION ALL
                    SELECT c1 FROM correlated_scalar_t2
                ) u
            ) a
        ) AS result
    """
    qt_not_exists_scalar_agg_union_derived """
        SELECT NOT EXISTS (
            SELECT * FROM (
                SELECT COUNT(*) FROM (
                    SELECT c1 FROM correlated_scalar_t1
                    UNION ALL
                    SELECT c1 FROM correlated_scalar_t2
                ) u
            ) a
        ) AS result
    """

    sql """
        drop table if exists correlated_scalar_mark_join;
    """
    sql """
        create table correlated_scalar_mark_join
                (k bigint, g bigint, x bigint)
                ENGINE=OLAP
        DUPLICATE KEY(k, g, x)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
        "replication_num" = "1"
        );
    """
    sql """
        insert into correlated_scalar_mark_join values (1,10,7),(2,20,9);
    """

    sql """
        drop table if exists correlated_scalar_mark_in;
    """
    sql """
        create table correlated_scalar_mark_in
                (k bigint, g bigint)
                ENGINE=OLAP
        DUPLICATE KEY(k, g)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(k) BUCKETS 1
        PROPERTIES (
        "replication_num" = "1"
        );
    """
    sql """
        insert into correlated_scalar_mark_in values (1,10);
    """

    sql """
        drop table if exists correlated_scalar_mark_src;
    """
    sql """
        create table correlated_scalar_mark_src
                (g bigint, x bigint)
                ENGINE=OLAP
        DUPLICATE KEY(g, x)
        COMMENT 'OLAP'
        DISTRIBUTED BY HASH(g) BUCKETS 1
        PROPERTIES (
        "replication_num" = "1"
        );
    """
    sql """
        insert into correlated_scalar_mark_src values (10,7),(20,9),(20,10);
    """

    // A preceding mark join (ifnull(o.k in (...), false)) must not be eliminated into a
    // left semi join when a later correlated scalar subquery will synthesize the runtime
    // assert_true(count(*) <= 1): the elimination prunes the rows that reach the generated
    // assertion. outer row (k=2,g=20,x=9) has no IN match (so a semi join drops it) but its
    // scalar group g=20 has two rows, so the retained mark join sends it to the assertion and
    // raises the error while the eliminated plan silently suppresses it.
    test {
        sql """
            select k from correlated_scalar_mark_join o
            where ifnull(o.k in (select i.k from correlated_scalar_mark_in i where i.g = o.g), false)
              and o.x = (select u.x from correlated_scalar_mark_src u where u.g = o.g);
        """
        exception "correlate scalar subquery must return only 1 row"
    }

    // The subquery returns the any_value of the domain of an outer row, that is the value of an
    // arbitrary row of that domain: the rewrite evaluates the subquery once for every correlation
    // key, so the duplicate c1 values of correlated_scalar_t1 would share one any_value, while the
    // original subquery evaluates the any_value of every outer row on its own and may pick a
    // different row for each of them, so the subquery is reported instead of rewriting it
    test {
        sql """
            select c1, (select any_value(correlated_scalar_t2.c2) from correlated_scalar_t2
                where correlated_scalar_t2.c2 < correlated_scalar_t1.c1) from correlated_scalar_t1;
        """
        exception "Unsupported correlated subquery with grouping and/or aggregation"
    }
    // the same any_value as the value which an IN subquery compares with the outer expression
    test {
        sql """
            select c1 from correlated_scalar_t1 where c1 in
                (select any_value(correlated_scalar_t2.c2) from correlated_scalar_t2
                 where correlated_scalar_t2.c2 < correlated_scalar_t1.c2);
        """
        exception "Unsupported correlated subquery with grouping and/or aggregation"
    }

    // The grouping sets of the subquery are computed by a repeat node above the aggregation of the
    // domain, and the rewrite which unnests the subquery reads the aggregation of that domain from
    // below the repeat: the grouping sets of a repeat above the correlated predicate would be
    // computed for the rows of every correlation key together, so the subquery is reported instead
    // of building a plan whose correlation predicate no aggregation below it can carry
    test {
        sql """
            select c1 from correlated_scalar_t1 where c1 = (select count(*)
                from correlated_scalar_t2 where correlated_scalar_t2.c1 = correlated_scalar_t1.c1
                group by grouping sets ((correlated_scalar_t2.c2), ()));
        """
        exception "access outer query's column before grouping sets is not supported"
    }
}

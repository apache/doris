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

// SU 'user' WITH ROLES (...): a session-narrowed identity switch (MySQL's proxy-user model with a
// mandatory role list). A service account holding PROXY_PRIV runs a session as a person, restricted
// to a subset of the person's granted roles; Doris enforces the narrowed privileges, the person's
// direct grants are inert under the switch, name visibility follows the narrowed set, the switch is
// one-shot, and the same person's own login is unaffected.
suite("test_su_session_narrowing", "p0,auth") {
    String svc = 'su_narrow_svc'
    String person = 'su_narrow_person'
    String pwd = 'C123_567p'
    String tenantRole = 'su_narrow_tenant'
    String otherRole = 'su_narrow_other'
    String extraRole = 'su_narrow_extra'
    String limitedRole = 'su_narrow_limited'
    String readerRole = 'su_narrow_reader'
    String roleDb = 'su_narrow_role_db'
    String ownDb = 'su_narrow_own_db'

    try_sql("DROP ROW POLICY IF EXISTS su_narrow_tenant_rows ON ${roleDb}.t")
    try_sql("DROP ROW POLICY IF EXISTS su_narrow_extra_rows ON ${roleDb}.t")
    try_sql("DROP ROW POLICY IF EXISTS su_narrow_person_rows ON ${roleDb}.t")
    try_sql("DROP ROW POLICY IF EXISTS su_narrow_limited_rows ON ${roleDb}.p")
    try_sql("DROP ROW POLICY IF EXISTS su_narrow_person_p_rows ON ${roleDb}.p")
    try_sql("DROP USER ${svc}")
    try_sql("DROP USER ${person}")
    try_sql("DROP ROLE ${tenantRole}")
    try_sql("DROP ROLE ${otherRole}")
    try_sql("DROP ROLE ${extraRole}")
    try_sql("DROP ROLE ${limitedRole}")
    try_sql("DROP ROLE ${readerRole}")
    sql """DROP DATABASE IF EXISTS ${roleDb}"""
    sql """DROP DATABASE IF EXISTS ${ownDb}"""

    sql """CREATE DATABASE ${roleDb}"""
    sql """CREATE DATABASE ${ownDb}"""
    sql """CREATE TABLE ${roleDb}.t (k INT) DISTRIBUTED BY HASH(k) BUCKETS 1
           PROPERTIES ('replication_num' = '1')"""
    sql """CREATE TABLE ${ownDb}.t (k INT) DISTRIBUTED BY HASH(k) BUCKETS 1
           PROPERTIES ('replication_num' = '1')"""
    sql """INSERT INTO ${roleDb}.t VALUES (1), (2)"""
    sql """INSERT INTO ${ownDb}.t VALUES (1)"""

    sql """CREATE ROLE ${tenantRole}"""
    sql """CREATE ROLE ${otherRole}"""
    sql """CREATE ROLE ${extraRole}"""
    sql """CREATE USER '${person}' IDENTIFIED BY '${pwd}'"""
    sql """CREATE USER '${svc}' IDENTIFIED BY '${pwd}'"""
    // the person: a tenant role on one database, a direct grant on another, and a second role
    // the switch will leave out
    sql """GRANT SELECT_PRIV ON ${roleDb}.* TO ROLE '${tenantRole}'"""
    sql """GRANT '${tenantRole}' TO '${person}'@'%'"""
    sql """GRANT '${extraRole}' TO '${person}'@'%'"""
    sql """GRANT SELECT_PRIV ON ${ownDb}.* TO '${person}'@'%'"""
    // row policies: one PERMISSIVE per role (OR-ed for whoever holds the roles), one RESTRICTIVE
    // bound to the person (follows the identity): the person's own session sees k IN (1, 2), a
    // session narrowed to the tenant role sees k = 1 only
    sql """CREATE ROW POLICY su_narrow_tenant_rows ON ${roleDb}.t AS PERMISSIVE
           TO ROLE '${tenantRole}' USING (k = 1)"""
    sql """CREATE ROW POLICY su_narrow_extra_rows ON ${roleDb}.t AS PERMISSIVE
           TO ROLE '${extraRole}' USING (k = 2)"""
    sql """CREATE ROW POLICY su_narrow_person_rows ON ${roleDb}.t AS RESTRICTIVE
           TO '${person}'@'%' USING (k < 3)"""
    // a second table read through two more roles of the person: both grant SELECT on it, one also
    // carries a RESTRICTIVE policy, and the person carries one by name
    sql """CREATE TABLE ${roleDb}.p (k1 INT, k2 INT) DISTRIBUTED BY HASH(k1) BUCKETS 1
           PROPERTIES ('replication_num' = '1')"""
    sql """INSERT INTO ${roleDb}.p VALUES (1, 1), (2, 1), (1, 5), (2, 5)"""
    sql """CREATE ROLE ${limitedRole}"""
    sql """CREATE ROLE ${readerRole}"""
    sql """GRANT SELECT_PRIV ON ${roleDb}.p TO ROLE '${limitedRole}'"""
    sql """GRANT SELECT_PRIV ON ${roleDb}.p TO ROLE '${readerRole}'"""
    sql """GRANT '${limitedRole}', '${readerRole}' TO '${person}'@'%'"""
    sql """CREATE ROW POLICY su_narrow_limited_rows ON ${roleDb}.p AS RESTRICTIVE
           TO ROLE '${limitedRole}' USING (k1 = 1)"""
    sql """CREATE ROW POLICY su_narrow_person_p_rows ON ${roleDb}.p AS RESTRICTIVE
           TO '${person}'@'%' USING (k2 = 1)"""
    // the service account: nothing but the right to switch
    sql """GRANT PROXY_PRIV ON *.*.* TO '${svc}'@'%'"""
    // the framework connects with the default database in the URL, which needs a privilege on it
    sql """GRANT SELECT_PRIV ON ${context.config.defaultDb}.* TO '${svc}'@'%'"""
    sql """GRANT SELECT_PRIV ON ${context.config.defaultDb}.* TO '${person}'@'%'"""
    if (isCloudMode()) {
        // compute-group USAGE is placement: the narrowed session runs in the person's lane
        def clusters = sql """SHOW CLUSTERS"""
        assertTrue(!clusters.isEmpty())
        def validCluster = clusters[0][0]
        sql """GRANT USAGE_PRIV ON CLUSTER `${validCluster}` TO '${person}'@'%'"""
        sql """GRANT USAGE_PRIV ON CLUSTER `${validCluster}` TO '${svc}'@'%'"""
    }

    try {
        // PROXY_PRIV is a global privilege, listed like any other
        test {
            sql """GRANT PROXY_PRIV ON ${roleDb}.* TO '${svc}'@'%'"""
            exception "PROXY_PRIV"
        }
        def grants = sql """SHOW GRANTS FOR '${svc}'@'%'"""
        assertTrue(grants.toString().contains("Proxy_priv"))

        // without PROXY_PRIV (or ADMIN_PRIV) the switch is refused
        connect(person, pwd, context.config.jdbcUrl) {
            test {
                sql """SU '${person}'@'%' WITH ROLES ('${tenantRole}')"""
                exception "PROXY_PRIV"
            }
        }

        // the ceiling is the target's granted roles: a role the person does not hold is refused
        connect(svc, pwd, context.config.jdbcUrl) {
            test {
                sql """SU '${person}'@'%' WITH ROLES ('${otherRole}')"""
                exception "not granted"
            }
            // PROXY_PRIV is a lesser privilege than ADMIN_PRIV: the built-in accounts are never a
            // target and the built-in administrative roles are never requested
            test {
                sql """SU 'admin'@'%' WITH ROLES ('admin')"""
                exception "forbidden"
            }
            test {
                sql """SU '${person}'@'%' WITH ROLES ('operator')"""
                exception "Invalid role"
            }
        }

        connect(svc, pwd, context.config.jdbcUrl) {
            // before the switch the service account sees nothing of the person's
            test {
                sql """SELECT * FROM ${roleDb}.t"""
                exception "denied"
            }

            sql """SU '${person}'@'%' WITH ROLES ('${tenantRole}')"""

            // the session is the person, narrowed to the requested role
            def who = sql """SELECT current_user()"""
            assertTrue(who[0][0].toString().contains(person))
            def narrowed = sql """SELECT CAST(session_is_narrowed() AS INT)"""
            assertEquals(1, narrowed[0][0] as int)

            // the requested role's grant works, under the requested role's row policy only: the
            // excluded role's PERMISSIVE policy does not widen the rows, the person's own applies
            def rows = sql """SELECT k FROM ${roleDb}.t ORDER BY k"""
            assertEquals(1, rows.size())
            assertEquals(1, rows[0][0] as int)
            // ... the person's direct grant is inert under the switch
            test {
                sql """SELECT * FROM ${ownDb}.t"""
                exception "denied"
            }

            // name visibility follows the narrowed set, on the FE and through the BE scanners
            def dbs = sql """SHOW DATABASES LIKE '${ownDb}'"""
            assertEquals(0, dbs.size())
            def visibleRole = sql """SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '${roleDb}'"""
            assertEquals(1, visibleRole[0][0] as int)
            def visibleOwn = sql """SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = '${ownDb}'"""
            assertEquals(0, visibleOwn[0][0] as int)
            // placement listings agree on both legs: SHOW WORKLOAD GROUPS (answered by this FE) and
            // information_schema.workload_groups (answered through the BE) list the same groups
            def shownGroups = sql """SHOW WORKLOAD GROUPS"""
            def scannedGroups = sql """SELECT COUNT(*) FROM information_schema.workload_groups"""
            assertEquals(shownGroups.size(), scannedGroups[0][0] as int)

            // one-shot: a switched session cannot switch again, not even to itself
            test {
                sql """SU '${svc}'@'%' WITH ROLES ('${tenantRole}')"""
                exception "already-switched"
            }

            // a persisted job re-plans its read later under the stored identity, where the
            // narrowing cannot follow: a narrowed session mints none
            test {
                sql """EXPORT TABLE ${roleDb}.t TO "file:///tmp/${roleDb}/" """
                exception "session-narrowed"
            }
            test {
                sql """CREATE JOB ${roleDb}_job ON SCHEDULE EVERY 1 DAY
                       DO INSERT INTO ${roleDb}.t SELECT * FROM ${roleDb}.t"""
                exception "session-narrowed"
            }

            // the switcher is not the person: the "self" exemptions of SET PASSWORD and SET PROPERTY
            // are closed under the switch
            test {
                sql """SET PASSWORD = PASSWORD('${pwd}')"""
                exception "denied"
            }
            test {
                sql """SET PROPERTY 'default_init_catalog' = 'internal'"""
                exception "denied"
            }
        }

        // the session holds exactly the listed roles: the grants of those roles and the row policies
        // bound to those roles. A policy bound to a role outside the list does not apply; the policy
        // bound to the person by name applies whatever the list
        connect(svc, pwd, context.config.jdbcUrl) {
            sql """SU '${person}'@'%' WITH ROLES ('${limitedRole}')"""
            def rows = sql """SELECT k1, k2 FROM ${roleDb}.p ORDER BY k1, k2"""
            assertEquals([[1, 1]], rows.collect { [it[0] as int, it[1] as int] })
        }
        connect(svc, pwd, context.config.jdbcUrl) {
            sql """SU '${person}'@'%' WITH ROLES ('${readerRole}')"""
            def rows = sql """SELECT k1, k2 FROM ${roleDb}.p ORDER BY k1, k2"""
            assertEquals([[1, 1], [2, 1]], rows.collect { [it[0] as int, it[1] as int] })
        }
        connect(svc, pwd, context.config.jdbcUrl) {
            sql """SU '${person}'@'%' WITH ROLES ('${limitedRole}', '${readerRole}')"""
            def rows = sql """SELECT k1, k2 FROM ${roleDb}.p ORDER BY k1, k2"""
            assertEquals([[1, 1]], rows.collect { [it[0] as int, it[1] as int] })
        }

        // the person's own login is untouched: both grants live, both roles' policies apply,
        // nothing is narrowed
        connect(person, pwd, context.config.jdbcUrl) {
            def own = sql """SELECT COUNT(*) FROM ${ownDb}.t"""
            assertEquals(1, own[0][0] as int)
            def role = sql """SELECT COUNT(*) FROM ${roleDb}.t"""
            assertEquals(2, role[0][0] as int)
            // every role the person holds counts, the limited one's policy included
            def limited = sql """SELECT k1, k2 FROM ${roleDb}.p ORDER BY k1, k2"""
            assertEquals([[1, 1]], limited.collect { [it[0] as int, it[1] as int] })
            def narrowed = sql """SELECT CAST(session_is_narrowed() AS INT)"""
            assertEquals(0, narrowed[0][0] as int)
        }
    } finally {
        try_sql("DROP ROW POLICY IF EXISTS su_narrow_tenant_rows ON ${roleDb}.t")
        try_sql("DROP ROW POLICY IF EXISTS su_narrow_extra_rows ON ${roleDb}.t")
        try_sql("DROP ROW POLICY IF EXISTS su_narrow_person_rows ON ${roleDb}.t")
        try_sql("DROP ROW POLICY IF EXISTS su_narrow_limited_rows ON ${roleDb}.p")
        try_sql("DROP ROW POLICY IF EXISTS su_narrow_person_p_rows ON ${roleDb}.p")
        try_sql("DROP USER ${svc}")
        try_sql("DROP USER ${person}")
        try_sql("DROP ROLE ${tenantRole}")
        try_sql("DROP ROLE ${otherRole}")
        try_sql("DROP ROLE ${extraRole}")
        try_sql("DROP ROLE ${limitedRole}")
        try_sql("DROP ROLE ${readerRole}")
        try_sql("DROP DATABASE IF EXISTS ${roleDb}")
        try_sql("DROP DATABASE IF EXISTS ${ownDb}")
    }
}

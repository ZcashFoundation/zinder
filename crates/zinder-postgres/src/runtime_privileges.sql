-- A session can reset its startup role or switch to a non-inherited membership.
WITH runtime_roles AS (
    SELECT oid, rolcreatedb, rolcreaterole, rolsuper
    FROM pg_catalog.pg_roles
    WHERE rolname IN (session_user, current_user) OR pg_catalog.pg_has_role(session_user, oid, 'SET')
), relations AS (
    SELECT oid, relname, relkind, relowner
    FROM pg_catalog.pg_class WHERE relnamespace = pg_catalog.to_regnamespace($1)
)
SELECT EXISTS (
    SELECT FROM runtime_roles r
    WHERE r.rolcreatedb OR r.rolcreaterole OR r.rolsuper
       OR EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid AND m.admin_option)
       OR pg_catalog.has_database_privilege(r.oid, pg_catalog.current_database(), 'CREATE,TEMP')
       OR EXISTS (SELECT FROM pg_catalog.pg_database d
                  WHERE d.datname = pg_catalog.current_database()
                    AND pg_catalog.pg_has_role(r.oid, d.datdba, 'MEMBER'))
       OR EXISTS (
           SELECT FROM pg_catalog.pg_namespace n
           WHERE pg_catalog.has_schema_privilege(r.oid, n.oid, 'CREATE')
              OR (n.oid = pg_catalog.to_regnamespace($1)
                  AND pg_catalog.has_schema_privilege(r.oid, n.oid, 'USAGE WITH GRANT OPTION'))
              OR ((n.oid = pg_catalog.to_regnamespace($1)
                   OR (n.nspname NOT IN ('pg_catalog', 'information_schema')
                       AND NOT pg_catalog.starts_with(n.nspname, 'pg_toast')))
                  AND pg_catalog.pg_has_role(r.oid, n.nspowner, 'MEMBER'))
       )
       OR EXISTS (SELECT FROM relations c WHERE pg_catalog.pg_has_role(r.oid, c.relowner, 'MEMBER'))
) AS can_administer, EXISTS (
    -- MEMBER includes the login itself and indirect grants, even when a
    -- membership disables both INHERIT and SET.
    SELECT FROM runtime_roles r CROSS JOIN pg_catalog.pg_roles elevated
    WHERE (elevated.rolreplication OR elevated.rolbypassrls
           OR pg_catalog.starts_with(elevated.rolname, 'pg_'))
      AND pg_catalog.pg_has_role(r.oid, elevated.oid, 'MEMBER')
) AS has_privileged_role, EXISTS (
    SELECT FROM runtime_roles r CROSS JOIN relations c
    WHERE CASE
        WHEN c.relkind = 'S' THEN pg_catalog.has_sequence_privilege(r.oid, c.oid, 'SELECT,USAGE,UPDATE')
        WHEN c.relkind IN ('r', 'p', 'f', 'v', 'm') THEN
            pg_catalog.has_table_privilege(r.oid, c.oid, 'TRIGGER, DELETE WITH GRANT OPTION, TRUNCATE WITH GRANT OPTION')
            OR pg_catalog.has_any_column_privilege(r.oid, c.oid,
                'REFERENCES, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION')
            OR CASE WHEN pg_catalog.current_setting('server_version_num')::pg_catalog.int4 >= 170000
                    THEN pg_catalog.has_table_privilege(r.oid, c.oid, 'MAINTAIN') ELSE false END
            OR (NOT ($2 AND c.relname::pg_catalog.text = ANY($4))
                AND pg_catalog.has_table_privilege(r.oid, c.oid, 'TRUNCATE'))
            OR CASE
                -- Only writers can modify canonical tables. The migration ledger is read-only.
                WHEN NOT $2 OR NOT (c.relname::pg_catalog.text = ANY($3)) THEN
                    pg_catalog.has_table_privilege(r.oid, c.oid, 'DELETE')
                    OR pg_catalog.has_any_column_privilege(r.oid, c.oid, 'INSERT,UPDATE')
                WHEN c.relname = 'store_metadata' THEN
                    pg_catalog.has_table_privilege(r.oid, c.oid, 'INSERT,UPDATE,DELETE')
                    OR EXISTS (
                        SELECT FROM pg_catalog.pg_attribute a
                        WHERE a.attrelid = c.oid AND NOT a.attisdropped
                          AND a.attname IN ('id','store_identity','schema_version','compat_floor','migration_journal')
                          AND pg_catalog.has_column_privilege(r.oid, c.oid, a.attnum,
                              CASE WHEN a.attname = 'id' THEN 'UPDATE' ELSE 'INSERT,UPDATE' END)
                    )
                ELSE false
            END
        ELSE false
    END
) AS excess_data_privileges

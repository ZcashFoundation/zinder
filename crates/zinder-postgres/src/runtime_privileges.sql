-- A session can reset its startup role or switch to a non-inherited membership.
WITH runtime_roles AS (
    SELECT oid, rolcreatedb, rolcreaterole, rolsuper
    FROM pg_roles
    WHERE rolname IN (session_user, current_user) OR pg_has_role(session_user, oid, 'SET')
), relations AS (
    SELECT oid, relname, relkind, relowner
    FROM pg_class WHERE relnamespace = to_regnamespace($1)
)
SELECT EXISTS (
    SELECT FROM runtime_roles r
    WHERE r.rolcreatedb OR r.rolcreaterole OR r.rolsuper
       OR EXISTS (SELECT FROM pg_auth_members m WHERE m.member = r.oid AND m.admin_option)
       OR has_database_privilege(r.oid, current_database(), 'CREATE,TEMP')
       OR EXISTS (SELECT FROM pg_database d
                  WHERE d.datname = current_database() AND pg_has_role(r.oid, d.datdba, 'MEMBER'))
       OR EXISTS (
           SELECT FROM pg_namespace n
           WHERE has_schema_privilege(r.oid, n.oid, 'CREATE')
              OR (n.oid = to_regnamespace($1)
                  AND has_schema_privilege(r.oid, n.oid, 'USAGE WITH GRANT OPTION'))
              OR ((n.oid = to_regnamespace($1)
                   OR (n.nspname NOT IN ('pg_catalog', 'information_schema')
                       AND NOT starts_with(n.nspname, 'pg_toast')))
                  AND pg_has_role(r.oid, n.nspowner, 'MEMBER'))
       )
       OR EXISTS (SELECT FROM relations c WHERE pg_has_role(r.oid, c.relowner, 'MEMBER'))
) AS can_administer, EXISTS (
    SELECT FROM runtime_roles r CROSS JOIN pg_roles elevated
    WHERE elevated.rolname IN ('pg_read_server_files', 'pg_write_server_files', 'pg_execute_server_program')
      AND pg_has_role(r.oid, elevated.oid, 'USAGE')
) AS can_access_host, EXISTS (
    SELECT FROM runtime_roles r CROSS JOIN relations c
    WHERE CASE
        WHEN c.relkind = 'S' THEN has_sequence_privilege(r.oid, c.oid, 'SELECT,USAGE,UPDATE')
        WHEN c.relkind IN ('r', 'p', 'f', 'v', 'm') THEN
            has_table_privilege(r.oid, c.oid, 'TRIGGER, DELETE WITH GRANT OPTION, TRUNCATE WITH GRANT OPTION')
            OR has_any_column_privilege(r.oid, c.oid,
                'REFERENCES, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION')
            OR CASE WHEN current_setting('server_version_num')::int >= 170000
                    THEN has_table_privilege(r.oid, c.oid, 'MAINTAIN') ELSE false END
            OR (NOT ($2 AND c.relname::text = ANY($4))
                AND has_table_privilege(r.oid, c.oid, 'TRUNCATE'))
            OR CASE
                -- Only writers can modify canonical tables. The migration ledger is read-only.
                WHEN NOT $2 OR NOT (c.relname::text = ANY($3)) THEN
                    has_table_privilege(r.oid, c.oid, 'DELETE')
                    OR has_any_column_privilege(r.oid, c.oid, 'INSERT,UPDATE')
                WHEN c.relname = 'store_metadata' THEN
                    has_table_privilege(r.oid, c.oid, 'INSERT,UPDATE,DELETE')
                    OR EXISTS (
                        SELECT FROM pg_attribute a
                        WHERE a.attrelid = c.oid AND NOT a.attisdropped
                          AND a.attname IN ('id','store_identity','schema_version','compat_floor','migration_journal')
                          AND has_column_privilege(r.oid, c.oid, a.attnum,
                              CASE WHEN a.attname = 'id' THEN 'UPDATE' ELSE 'INSERT,UPDATE' END)
                    )
                ELSE false
            END
        ELSE false
    END
) AS excess_data_privileges

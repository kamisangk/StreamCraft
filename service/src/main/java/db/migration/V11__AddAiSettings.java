package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Deliberately do not import secrets or enable external calls from the process environment. */
public class V11__AddAiSettings extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (var sql = context.getConnection().createStatement()) {
            sql.execute("""
                    create table ai_settings (
                        id integer primary key check (id = 1), revision bigint not null,
                        enabled boolean not null, drafts_enabled boolean not null,
                        deployments_enabled boolean not null, inspections_enabled boolean not null,
                        model_enabled boolean not null, base_url varchar(1024) not null,
                        model_name varchar(255) not null, encrypted_key text, timeout_ms integer not null
                    )
                    """);
            sql.execute("""
                    insert into ai_settings(id, revision, enabled, drafts_enabled, deployments_enabled,
                        inspections_enabled, model_enabled, base_url, model_name, timeout_ms)
                    values (1, 0, false, false, false, false, false, '', '', 3000)
                    """);
        }
    }
}

package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

public class V4__AddFlinkAuthentication extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (var statement = context.getConnection().createStatement()) {
            statement.execute("alter table flink_runtime_target add column auth_type varchar(32) default 'NONE' not null");
            statement.execute("alter table flink_runtime_target add column auth_username varchar(255)");
            statement.execute("alter table flink_runtime_target add column header_names varchar(2048)");
            statement.execute("alter table flink_runtime_target add column encrypted_headers text");
        }
    }
}

package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

public class V5__AddFlinkTlsAndOAuth extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        var connection = context.getConnection();
        String database = connection.getMetaData().getDatabaseProductName();
        String largeText = database.equalsIgnoreCase("MySQL") ? "longtext" : "text";
        try (var statement = connection.createStatement()) {
            statement.execute("alter table flink_runtime_target add column token_url varchar(1024)");
            statement.execute("alter table flink_runtime_target add column client_id varchar(255)");
            statement.execute("alter table flink_runtime_target add column oauth_scope varchar(1024)");
            statement.execute("alter table flink_runtime_target add column custom_ca boolean default false not null");
            statement.execute("alter table flink_runtime_target add column mtls boolean default false not null");
            statement.execute("alter table flink_runtime_target add column encrypted_tls " + largeText);
            statement.execute("alter table flink_runtime_target add column connection_revision varchar(36)");
        }
    }
}

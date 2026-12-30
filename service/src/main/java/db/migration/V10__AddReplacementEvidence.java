package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

public class V10__AddReplacementEvidence extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (var statement = context.getConnection().createStatement()) {
            statement.execute("alter table deployments add column trigger_id varchar(32)");
            statement.execute("alter table deployments add column savepoint_uri text");
            statement.execute("alter table deployments add column old_state varchar(32)");
            statement.execute("alter table deployments add column resume_phase varchar(32)");
        }
    }
}

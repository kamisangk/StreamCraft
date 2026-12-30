package db.migration;

import java.util.Locale;
import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Existing heads start at zero. They cannot establish which graph an older job used. */
public class V6__AddPipelineRevisions extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        var connection = context.getConnection();
        String database = connection.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
        String text = switch (database) {
            case "sqlite", "h2" -> "clob";
            case "mysql" -> "longtext";
            default -> throw new IllegalStateException("Unsupported database for pipeline revisions: " + database);
        };
        try (var statement = connection.createStatement()) {
            statement.execute("alter table pipelines add column edit_revision bigint default 0 not null");
            // Deleting an editable head must leave the history usable by execution records.
            statement.execute("""
                    create table pipeline_revisions (
                        pipeline_id bigint not null,
                        revision bigint not null,
                        encrypted_definition %s not null,
                        primary key (pipeline_id, revision)
                    )
                    """.formatted(text));
            if (database.equals("sqlite")) {
                // Pre-Flyway Hibernate tables lack AUTOINCREMENT and can reuse a deleted rowid.
                statement.execute("create table pipeline_identity (last_id integer not null)");
                statement.execute("insert into pipeline_identity select coalesce(max(id), 0) from pipelines");
                statement.execute("""
                        update pipeline_identity set last_id = max(last_id,
                            coalesce((select seq from sqlite_sequence where name = 'pipelines'), 0))
                        """);
            }
        }
    }
}

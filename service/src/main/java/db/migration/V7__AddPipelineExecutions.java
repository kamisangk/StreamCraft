package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Historical jobs deliberately have no entry. Only the active reference fences deletion. */
public class V7__AddPipelineExecutions extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (var statement = context.getConnection().createStatement()) {
            statement.execute("""
                    create table pipeline_executions (
                        deployment_id varchar(36) primary key,
                        pipeline_id bigint not null,
                        revision bigint not null,
                        job_id varchar(32) not null unique,
                        target_fingerprint varchar(64) not null,
                        issued_at_ms bigint not null,
                        expires_at_ms bigint not null,
                        submitted_at_ms bigint,
                        active_pipeline_id bigint unique,
                        constraint ck_execution_active check (active_pipeline_id = pipeline_id),
                        constraint fk_active_execution foreign key (active_pipeline_id) references pipelines(id),
                        constraint fk_execution_revision foreign key (pipeline_id, revision)
                            references pipeline_revisions(pipeline_id, revision)
                    )
                    """);
        }
    }
}

package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

/** Reuse V7's unique active execution, including for an unacknowledged submission. */
public class V8__AddDeployments extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (var statement = context.getConnection().createStatement()) {
            statement.execute("""
                    create table deployments (
                        deployment_id varchar(36) primary key,
                        pipeline_id bigint not null,
                        attempt_no bigint not null,
                        plan_id varchar(36) not null unique,
                        plan_json text not null,
                        username varchar(50) not null,
                        request_key varchar(36) not null,
                        owner_token varchar(36) not null,
                        phase varchar(32) not null,
                        version bigint not null,
                        polls integer not null,
                        next_check_ms bigint,
                        constraint uk_deployment_request unique (username, request_key),
                        constraint uk_deployment_attempt unique (pipeline_id, attempt_no),
                        constraint fk_deployment_execution foreign key (deployment_id)
                            references pipeline_executions(deployment_id)
                    )
                    """);
            statement.execute("create index idx_deployment_due on deployments(next_check_ms)");
            statement.execute("""
                    create table deployment_events (
                        deployment_id varchar(36) not null,
                        version bigint not null,
                        recorded_at_ms bigint not null,
                        phase varchar(32) not null,
                        reason varchar(32) not null,
                        raw_state varchar(32) not null,
                        primary key (deployment_id, version),
                        constraint fk_event_deployment foreign key (deployment_id)
                            references deployments(deployment_id)
                    )
                    """);
        }
    }
}

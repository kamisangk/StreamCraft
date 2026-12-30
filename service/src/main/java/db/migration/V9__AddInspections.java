package db.migration;

import org.flywaydb.core.api.migration.BaseJavaMigration;
import org.flywaydb.core.api.migration.Context;

public class V9__AddInspections extends BaseJavaMigration {
    @Override
    public void migrate(Context context) throws Exception {
        try (var statement = context.getConnection().createStatement()) {
            statement.execute("""
                    create table inspection_schedules (
                        schedule_id varchar(36) primary key,
                        username varchar(50) not null,
                        plan_json text not null,
                        revision bigint not null,
                        enabled boolean not null,
                        next_due_ms bigint,
                        active_run_id varchar(36)
                    )
                    """);
            statement.execute("create index idx_inspection_due on inspection_schedules(next_due_ms)");
            statement.execute("create index idx_inspection_owner on inspection_schedules(username)");
            statement.execute("""
                    create table inspection_runs (
                        run_id varchar(36) primary key,
                        schedule_id varchar(36) not null,
                        revision bigint not null,
                        due_ms bigint not null,
                        scheduled_ms bigint,
                        request_id varchar(36),
                        status varchar(16) not null,
                        report_json text,
                        constraint fk_inspection_schedule foreign key (schedule_id)
                            references inspection_schedules(schedule_id),
                        constraint uk_inspection_due unique (schedule_id, scheduled_ms),
                        constraint uk_inspection_request unique (schedule_id, request_id),
                        constraint ck_inspection_kind check (
                            (request_id is null and scheduled_ms is not null and scheduled_ms = due_ms)
                            or (request_id is not null and scheduled_ms is null))
                    )
                    """);
            statement.execute("create index idx_inspection_history on inspection_runs(schedule_id, due_ms)");
        }
    }
}

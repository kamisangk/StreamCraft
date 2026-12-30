package com.streamcraft.service.pipeline.service;

import org.springframework.test.context.TestPropertySource;

/** Run the same acceptance and shutdown checks on the default single-connection store. */
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:sqlite::memory:", "spring.datasource.driver-class-name=org.sqlite.JDBC",
        "spring.datasource.hikari.maximum-pool-size=1",
        "spring.jpa.database-platform=com.streamcraft.service.config.StreamCraftSQLiteDialect"
})
class PipelineExecutionSqliteTestCase extends PipelineExecutionSnapshotsTestCase {
}

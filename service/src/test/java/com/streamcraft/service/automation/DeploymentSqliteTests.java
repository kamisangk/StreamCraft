package com.streamcraft.service.automation;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:sqlite::memory:", "spring.datasource.driver-class-name=org.sqlite.JDBC",
        "spring.datasource.hikari.maximum-pool-size=1",
        "spring.jpa.database-platform=com.streamcraft.service.config.StreamCraftSQLiteDialect"})
class DeploymentSqliteTests extends DeploymentCoordinatorTests {}

package com.streamcraft.service.scheduler;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = {"spring.datasource.url=jdbc:sqlite::memory:",
        "spring.datasource.driver-class-name=org.sqlite.JDBC", "spring.datasource.hikari.maximum-pool-size=1"})
class InspectionSqliteTestCase extends InspectionEngineTestCase {}

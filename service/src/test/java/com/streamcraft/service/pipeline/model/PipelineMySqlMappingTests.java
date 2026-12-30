package com.streamcraft.service.pipeline.model;

import static org.assertj.core.api.Assertions.assertThat;

import org.hibernate.boot.MetadataSources;
import org.hibernate.boot.model.naming.CamelCaseToUnderscoresNamingStrategy;
import org.hibernate.boot.model.naming.Identifier;
import org.hibernate.boot.registry.StandardServiceRegistryBuilder;
import org.hibernate.cfg.JdbcSettings;
import org.hibernate.dialect.MySQLDialect;
import org.junit.jupiter.api.Test;

class PipelineMySqlMappingTests {
    @Test
    void definitionJsonMatchesFlywayV1LongTextColumn() {
        try (var registry = new StandardServiceRegistryBuilder()
                .applySetting(JdbcSettings.DIALECT, MySQLDialect.class)
                .applySetting(JdbcSettings.ALLOW_METADATA_ON_BOOT, false)
                .build()) {
            var metadata = new MetadataSources(registry)
                    .addAnnotatedClass(Pipeline.class)
                    .getMetadataBuilder()
                    .applyPhysicalNamingStrategy(new CamelCaseToUnderscoresNamingStrategy())
                    .build();
            var table = metadata.getEntityBinding(Pipeline.class.getName()).getTable();
            var definition = table.getColumn(Identifier.toIdentifier("definition_json"));

            assertThat(definition.getSqlType(metadata)).isEqualToIgnoringCase("longtext");
        }
    }
}

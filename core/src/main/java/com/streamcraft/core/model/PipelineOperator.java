package com.streamcraft.core.model;

import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;

public enum PipelineOperator {
    KAFKA_SOURCE,
    JDBC_SOURCE,
    REDIS_SOURCE,
    HTTP_SOURCE,
    MYSQL_SOURCE,
    ELASTICSEARCH_SOURCE,
    INFLUXDB_SOURCE,
    HDFS_FILE_SOURCE,
    KAFKA_SINK,
    JDBC_SINK,
    REDIS_SINK,
    MYSQL_SINK,
    ELASTICSEARCH_SINK,
    INFLUXDB_SINK,
    HDFS_FILE_SINK,

    // Transform operators
    METADATA,
    FIELD_MAPPER,
    JSON_PATH,
    REGEX_EXTRACT,
    REGEX_REPLACE,
    STRING_PROCESS,
    SPLIT,
    FILL_NULL,
    JDBC_LOOKUP,
    PUT,
    PRUNE,
    RENAME,
    DESERIALIZE,
    SERIALIZE,
    FILTER,
    GROK,
    CAST,
    EVAL,
    CUSTOM_CODE,
    AGGREGATE,
    DEDUPLICATE,
    LOOKUP_ENRICH,
    LOOKUP_JOIN,
    STREAM_JOIN,
    FLATTEN,
    EXPLODE,
    DATA_QUALITY,
    TIME_DERIVE,
    MASK_HASH,
    CASE_WHEN,
    ROUTE,
    JSON_PARSER,
    JOIN,

    @JsonEnumDefaultValue
    UNKNOWN
}

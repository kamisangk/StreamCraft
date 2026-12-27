package com.streamcraft.core.runtime;

import com.streamcraft.core.model.DataEntity;
import com.streamcraft.core.model.PipelineNode;
import com.streamcraft.shared.clickhouse.ClickHouseSinkConfig;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import org.apache.flink.streaming.api.datastream.DataStream;

public class ClickHouseSinkFactory {
    public void attach(DataStream<DataEntity> stream, PipelineNode sinkNode) {
        ClickHouseSinkConfig config = ClickHouseSinkConfig.parse(sinkNode.config());
        stream.addSink(new ClickHouseSinkFunction(config)).name(sinkNode.name());
    }

    static final class ClickHouseSinkFunction extends WarehouseJsonSink {
        private static final long serialVersionUID = 1L;
        private final URI uri;

        ClickHouseSinkFunction(ClickHouseSinkConfig config) {
            super(config.write(), config.bulkSize());
            String sql = "INSERT INTO `" + config.database() + "`.`" + config.table() + "` FORMAT JSONEachRow";
            String query = URLEncoder.encode(sql, StandardCharsets.UTF_8).replace("+", "%20");
            // A checkpoint must wait for asynchronous inserts to finish on the server.
            String async = config.asyncInsert() ? "&async_insert=1&wait_for_async_insert=1" : "";
            uri = URI.create(config.host() + "/?wait_end_of_query=1" + async + "&query=" + query);
        }

        @Override
        void sendBatch(byte[] body, int rows, int attempt) throws IOException, InterruptedException {
            HttpResponse<String> response = send(request(uri)
                    .header("Content-Type", "application/x-ndjson")
                    .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                    .build());
            if (response.statusCode() / 100 != 2) {
                throw new IllegalStateException("ClickHouse insert failed with HTTP status " + response.statusCode() + ".");
            }
            // A late ClickHouse exception may arrive after the HTTP 200 headers.
            if (!response.body().isBlank() || response.headers().firstValue("X-ClickHouse-Exception-Code").isPresent()) {
                throw new IllegalStateException("ClickHouse rejected the JSONEachRow insert.");
            }
        }
    }
}

package com.streamcraft.service.ai.web;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.json.JsonMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.regex.Pattern;

record StatusQuery(String question, Long pipelineId, String pipelineName, String conversationId) {

    private static final int MAX_BYTES = 10_240;
    private static final ObjectReader READER = JsonMapper.builder()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(com.fasterxml.jackson.core.StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .build().readerFor(StatusQuery.class);
    private static final Pattern ACTION = Pattern.compile(
            "(?i)\\b(start|stop|restart|cancel|delete|deploy|submit|update|save|run)\\b|启动|停止|重启|取消|删除|部署|提交|修改|保存");
    private static final Pattern STATUS = Pattern.compile(
            "(?i)\\b(status|state|health|healthy|summary|overview|running|failed|failures|doing|progress|stopped)\\b"
                    + "|状态|运行情况|健康|怎么样|失败|概览|汇总|运行中|进度");
    private static final Pattern METRICS = Pattern.compile("(?i)\\b(metrics?|duration)\\b|指标|时长");

    enum Intent { STATUS, METRICS, UNSUPPORTED }

    Intent intent() {
        if (ACTION.matcher(question).find()) {
            return Intent.UNSUPPORTED;
        }
        if (METRICS.matcher(question).find()) {
            return Intent.METRICS;
        }
        return STATUS.matcher(question).find() ? Intent.STATUS : Intent.UNSUPPORTED;
    }

    static StatusQuery read(HttpServletRequest request) {
        // Bound chunked requests too. Keep parser diagnostics and request text out of MVC logs.
        try {
            byte[] body = request.getInputStream().readNBytes(MAX_BYTES + 1);
            if (body.length > MAX_BYTES) {
                return null;
            }
            StatusQuery query = READER.readValue(body);
            return query != null && query.valid() ? query : null;
        } catch (IOException invalid) {
            return null;
        }
    }

    private boolean valid() {
        return question != null && !question.isBlank() && question.length() <= 1024
                && (pipelineId == null || pipelineId > 0)
                && (pipelineName == null || (pipelineId == null && !pipelineName.isBlank() && pipelineName.length() <= 255))
                && (conversationId == null || conversationId.length() == 36);
    }
}

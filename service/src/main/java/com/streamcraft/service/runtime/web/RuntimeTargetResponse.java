package com.streamcraft.service.runtime.web;

import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import java.time.Instant;
import java.util.List;

public record RuntimeTargetResponse(
        boolean configured,
        String type,
        String status,
        String statusMessage,
        String jobManagerUrl,
        String flinkVersion,
        Integer taskManagerCount,
        Integer totalSlots,
        Integer availableSlots,
        Instant lastValidatedAt,
        FlinkAuthType authType,
        String username,
        List<String> headerNames,
        boolean credentialsConfigured,
        String tokenUrl,
        String clientId,
        String scope,
        boolean customCa,
        boolean mtls) {

    public static RuntimeTargetResponse unconfigured() {
        return new RuntimeTargetResponse(
                false,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                FlinkAuthType.NONE,
                null,
                List.of(),
                false,
                null, null, null, false, false);
    }

    public static RuntimeTargetResponse from(FlinkRuntimeTarget entity) {
        return new RuntimeTargetResponse(
                true,
                entity.getType().name(),
                entity.getStatus().name(),
                entity.getStatusMessage(),
                entity.getJobManagerUrl(),
                entity.getFlinkVersion(),
                entity.getTaskManagerCount(),
                entity.getTotalSlots(),
                entity.getAvailableSlots(),
                entity.getLastValidatedAt(),
                entity.getAuthType(),
                entity.getAuthUsername(),
                entity.getHeaderNames() == null ? List.of() : List.of(entity.getHeaderNames().split(",")),
                entity.getEncryptedHeaders() != null,
                entity.getTokenUrl(),
                entity.getClientId(),
                entity.getOauthScope(),
                entity.isCustomCa(),
                entity.isMtls());
    }
}

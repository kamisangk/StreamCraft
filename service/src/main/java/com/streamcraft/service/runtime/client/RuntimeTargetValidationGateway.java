package com.streamcraft.service.runtime.client;

import java.util.Map;

public interface RuntimeTargetValidationGateway {

    StandaloneValidationResponse validateStandalone(String jobManagerUrl);
    default StandaloneValidationResponse validateStandalone(String jobManagerUrl, Map<String, String> headers) {
        if (!headers.isEmpty()) throw new UnsupportedOperationException("Gateway does not support authentication");
        return validateStandalone(jobManagerUrl);
    }
}

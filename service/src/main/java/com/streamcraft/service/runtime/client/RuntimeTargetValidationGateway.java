package com.streamcraft.service.runtime.client;

import com.streamcraft.service.flink.client.FlinkConnection;

public interface RuntimeTargetValidationGateway {

    StandaloneValidationResponse validateStandalone(String jobManagerUrl);

    default StandaloneValidationResponse validateStandalone(String jobManagerUrl, FlinkConnection connection) {
        throw new UnsupportedOperationException("Gateway does not support authentication");
    }
}

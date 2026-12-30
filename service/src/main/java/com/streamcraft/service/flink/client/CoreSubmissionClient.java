package com.streamcraft.service.flink.client;

import com.streamcraft.service.pipeline.client.SubmitFlinkJobResponse;

public interface CoreSubmissionClient {

    default boolean supportsRestore(String coreJarPath) {
        return false;
    }

    SubmitFlinkJobResponse submit(CoreSubmitRequest request);
}

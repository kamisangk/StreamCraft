package com.streamcraft.service.runtime.web;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

public record SaveStandaloneRuntimeTargetRequest(
        String jobManagerUrl,
        FlinkAuthType authType,
        String username,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String password,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String token,
        @Size(max = 16) List<@Valid @NotNull Header> headers,
        String tokenUrl,
        String clientId,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String clientSecret,
        String scope,
        Boolean customCa,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String trustStore,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String trustStorePassword,
        Boolean mtls,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String keyStore,
        @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String keyStorePassword) {

    public SaveStandaloneRuntimeTargetRequest(String jobManagerUrl, FlinkAuthType authType, String username,
            String password, String token, List<Header> headers) {
        this(jobManagerUrl, authType, username, password, token, headers,
                null, null, null, null, null, null, null, null, null, null);
    }

    public SaveStandaloneRuntimeTargetRequest(String jobManagerUrl) {
        this(jobManagerUrl, FlinkAuthType.NONE, null, null, null, List.of());
    }

    public record Header(String name, @JsonProperty(access = JsonProperty.Access.WRITE_ONLY) String value) {
        @Override
        public String toString() {
            return "Header[redacted]";
        }
    }

    @Override
    public String toString() {
        return "SaveStandaloneRuntimeTargetRequest[authType=" + authType + "]";
    }
}

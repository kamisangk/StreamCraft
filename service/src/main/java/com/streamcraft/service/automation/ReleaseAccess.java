package com.streamcraft.service.automation;

import com.streamcraft.service.ai.service.AssistantAccess;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.core.Authentication;
import org.springframework.stereotype.Service;

@Service
public class ReleaseAccess {
    private final AssistantAccess access;
    private final boolean enabled;

    public ReleaseAccess(AssistantAccess access, @Value("${streamcraft.ai.enabled:false}") boolean assistant,
                         @Value("${streamcraft.ai.deployments.enabled:false}") boolean deployments,
                         @Value("${streamcraft.pipeline.snapshots.enabled:true}") boolean snapshots) {
        this.access = access;
        this.enabled = assistant && deployments && snapshots;
    }

    public boolean enabled() {
        return enabled;
    }

    public boolean allowed(String owner) {
        return access.currentAdmin(owner);
    }

    boolean interactive(Authentication user) {
        return access.allowed(user);
    }
}

package com.streamcraft.service.scheduler;

import java.io.Serializable;
import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.web.context.annotation.SessionScope;

/** A new preview supersedes the previous one. The schedule ID makes confirmation retries idempotent. */
@Component
@SessionScope
public class InspectionPreviewSession implements Serializable {
    private record Preview(String id, String owner, InspectionPlan plan, Instant expiresAt) implements Serializable {}

    private Preview latest;

    synchronized String store(String owner, InspectionPlan plan, Instant now) {
        latest = new Preview(UUID.randomUUID().toString(), owner, plan, now.plusSeconds(300));
        return latest.id();
    }

    synchronized InspectionPlan reviewed(String owner, String id, Instant now) {
        if (latest == null || !latest.owner().equals(owner) || !latest.id().equals(id)) {
            throw new NoSuchElementException();
        }
        if (!now.isBefore(latest.expiresAt())) {
            latest = null;
            throw new IllegalStateException();
        }
        return latest.plan();
    }
}

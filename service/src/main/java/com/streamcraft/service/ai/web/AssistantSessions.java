package com.streamcraft.service.ai.web;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.stereotype.Component;
import org.springframework.web.context.annotation.SessionScope;

@Component
@SessionScope
public class AssistantSessions implements Serializable {

    private static final int LIMIT = 16;
    private static final Duration LIFETIME = Duration.ofMinutes(30);
    private final Map<String, Entry> entries = new LinkedHashMap<>();

    public synchronized String open(String owner, Long pipelineId, Instant now) {
        expire(now);
        if (entries.size() >= LIMIT) {
            entries.remove(entries.keySet().iterator().next());
        }
        String id = UUID.randomUUID().toString();
        entries.put(id, new Entry(owner, pipelineId, now.plus(LIFETIME), null));
        return id;
    }

    public synchronized Reference find(String owner, String id, Instant now) {
        expire(now);
        Entry entry = entries.get(id);
        return entry != null && entry.owner().equals(owner) ? new Reference(id, entry.pipelineId()) : null;
    }

    public synchronized Draft draft(String owner, String id, Instant now) {
        return find(owner, id, now) == null ? null : entries.get(id).draft();
    }

    // Compare and replace after compilation, without holding the session lock across model calls.
    public synchronized boolean publish(String owner, Draft next, Instant now) {
        String id = next.conversationId();
        Reference reference = find(owner, id, now);
        if (reference == null || !java.util.Objects.equals(reference.pipelineId(), next.pipelineId())) {
            return false;
        }
        Entry entry = entries.get(id);
        long revision = entry.draft() == null ? 0 : entry.draft().draftRevision();
        if (revision + 1 != next.draftRevision()) {
            return false;
        }
        entries.put(id, new Entry(owner, entry.pipelineId(), entry.expiresAt(), next));
        return true;
    }

    private void expire(Instant now) {
        entries.values().removeIf(entry -> !entry.expiresAt().isAfter(now));
    }

    private record Entry(String owner, Long pipelineId, Instant expiresAt, Draft draft) implements Serializable {}

    public record Reference(String conversationId, Long pipelineId) {}
}

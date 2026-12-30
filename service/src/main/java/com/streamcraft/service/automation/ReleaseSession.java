package com.streamcraft.service.automation;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Component;
import org.springframework.web.context.annotation.SessionScope;

/** A newer review in this session supersedes the earlier review of the same pipeline. */
@Component
@SessionScope
public class ReleaseSession implements Serializable {
    private final Map<String, ReleasePlan> plans = new LinkedHashMap<>();
    private final Map<Long, Long> pending = new LinkedHashMap<>();
    private long sequence;

    synchronized long begin(Long pipelineId) {
        long now = System.currentTimeMillis();
        plans.values().removeIf(other -> other.expiresAt() <= now || other.pipelineId().equals(pipelineId));
        if (pending.size() >= 16) pending.remove(pending.keySet().iterator().next());
        pending.put(pipelineId, ++sequence);
        return sequence;
    }

    synchronized void put(long ticket, ReleasePlan plan) {
        if (!pending.remove(plan.pipelineId(), ticket)) throw new ReleasePlans.Rejected(409, "CONFLICT");
        if (plans.size() >= 16) plans.remove(plans.keySet().iterator().next());
        plans.put(plan.planId(), plan);
    }

    synchronized ReleasePlan get(String owner, String id) {
        ReleasePlan plan = plans.get(id);
        if (plan == null || !plan.owner().equals(owner)) throw new ReleasePlans.Rejected(404, "NOT_FOUND");
        if (plan.expiresAt() <= System.currentTimeMillis()) {
            plans.remove(id);
            throw new ReleasePlans.Rejected(409, "CONFLICT");
        }
        return plan;
    }
}

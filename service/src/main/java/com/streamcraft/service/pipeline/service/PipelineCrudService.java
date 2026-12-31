package com.streamcraft.service.pipeline.service;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.model.Pipeline;
import com.streamcraft.service.pipeline.model.PipelineRunStatus;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import com.streamcraft.service.pipeline.web.SavePipelineRequest;
import java.time.Instant;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class PipelineCrudService {

    private final PipelineRepository repository;
    private final PipelineDefinitionService definitionService;
    private final PipelineRuntimeStateSupport runtimeStateSupport;
    private final UiMessageService messages;
    private final PipelineRevisionService revisions;
    private final PipelineExecutionSnapshots snapshots;
    private final TransactionTemplate transactions;
    private final PipelineRunClaimService claims;

    public PipelineCrudService(
            PipelineRepository repository,
            PipelineDefinitionService definitionService,
            PipelineRuntimeStateSupport runtimeStateSupport,
            UiMessageService messages,
            PipelineRevisionService revisions,
            PipelineExecutionSnapshots snapshots,
            TransactionTemplate transactions,
            PipelineRunClaimService claims) {
        this.repository = repository;
        this.definitionService = definitionService;
        this.runtimeStateSupport = runtimeStateSupport;
        this.messages = messages;
        this.revisions = revisions;
        this.snapshots = snapshots;
        this.transactions = transactions;
        this.claims = claims;
    }

    @Transactional
    public Pipeline save(SavePipelineRequest request) {
        String normalized = definitionService.normalizeAndValidateForSave(request.definitionJson());
        Pipeline pipeline;
        if (request.id() == null) {
            if (request.baseRevision() != null) throw new PipelineRevisionConflictException(messages);
            Pipeline created = new Pipeline();
            created.setName(request.name());
            created.setDescription(request.description());
            created.setDefinitionJson(normalized);
            created.setEditRevision(1);
            pipeline = revisions.createSqliteHead(created).map(this::getStored).orElseGet(() -> repository.save(created));
        } else {
            int updated = repository.updateDefinition(request.id(), request.baseRevision(), request.name(),
                    request.description(), normalized, Instant.now());
            if (updated != 1) {
                if (request.baseRevision() != null) throw new PipelineRevisionConflictException(messages);
                throw new IllegalArgumentException(messages.get("pipeline.error.notFound"));
            }
            pipeline = getStored(request.id());
        }
        revisions.append(pipeline);
        return pipeline;
    }

    public void delete(Long id) {
        Pipeline pipeline = getStored(id);
        // A 404 is a legacy display mapping only. It cannot authorize deletion of an unbound job.
        boolean needsEvidence = pipeline.getLastRunStatus() == PipelineRunStatus.RUNNING;
        var target = needsEvidence ? runtimeStateSupport.requireRuntimeTarget() : null;
        if (needsEvidence) {
            if (!snapshots.targetMatches(pipeline, target)) {
                throw new IllegalArgumentException(messages.get("pipeline.error.targetChanged"));
            }
            var observed = runtimeStateSupport.observeJob(target, pipeline.getLastJobId());
            if (!PipelineExecutionSnapshots.terminal(observed)) {
                throw new IllegalArgumentException(messages.get("pipeline.error.jobUnconfirmed"));
            }
        } else if (pipeline.getLastRunStatus() == null
                && (pipeline.getLastJobId() != null || pipeline.getLastSubmittedAt() != null)) {
            throw new IllegalArgumentException(messages.get("pipeline.error.jobUnconfirmed"));
        }
        snapshots.reconcileTerminal(id);
        transactions.executeWithoutResult(status -> {
            revisions.lock(pipeline);
            if (needsEvidence && !PipelineExecutionSnapshots.targetFingerprint(target).equals(
                    PipelineExecutionSnapshots.targetFingerprint(runtimeStateSupport.requireRuntimeTarget()))) {
                throw new IllegalArgumentException(messages.get("pipeline.error.targetChanged"));
            }
            snapshots.assertDeletable(id);
            if (claims.find(id).filter(claim -> claim.isActive()).isPresent()) {
                throw new IllegalArgumentException(messages.get("pipeline.error.stopBeforeDeletion"));
            }
            repository.delete(pipeline);
        });
    }

    private Pipeline getStored(Long id) {
        return repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException(messages.get("pipeline.error.notFound")));
    }
}

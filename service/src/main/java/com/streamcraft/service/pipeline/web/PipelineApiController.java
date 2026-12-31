package com.streamcraft.service.pipeline.web;

import com.streamcraft.service.pipeline.model.PipelineMetrics;
import com.streamcraft.service.pipeline.service.PipelineCrudService;
import com.streamcraft.service.pipeline.service.PipelineDefinitionService;
import com.streamcraft.service.pipeline.service.PipelineExecutionService;
import com.streamcraft.service.pipeline.service.PipelineRuntimeQueryService;
import com.streamcraft.service.security.InternalTokenFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/pipelines")
public class PipelineApiController {

    private static final String REVISION_HEADER = "X-Pipeline-Revision";

    private final PipelineCrudService pipelineCrudService;
    private final PipelineDefinitionService pipelineDefinitionService;
    private final PipelineRuntimeQueryService pipelineRuntimeQueryService;
    private final PipelineExecutionService pipelineExecutionService;

    public PipelineApiController(
            PipelineCrudService pipelineCrudService,
            PipelineDefinitionService pipelineDefinitionService,
            PipelineRuntimeQueryService pipelineRuntimeQueryService,
            PipelineExecutionService pipelineExecutionService) {
        this.pipelineCrudService = pipelineCrudService;
        this.pipelineDefinitionService = pipelineDefinitionService;
        this.pipelineRuntimeQueryService = pipelineRuntimeQueryService;
        this.pipelineExecutionService = pipelineExecutionService;
    }

    @PostMapping
    public ResponseEntity<PipelineSummaryResponse> save(@Valid @RequestBody SavePipelineRequest request) {
        var saved = pipelineCrudService.save(request);
        return ResponseEntity.status(HttpStatus.CREATED)
                .header(REVISION_HEADER, Long.toString(saved.getEditRevision()))
                .body(PipelineSummaryResponse.from(saved));
    }

    @GetMapping
    public List<PipelineSummaryResponse> list() {
        return pipelineRuntimeQueryService.listRuntimeStatusSnapshots().stream()
                .map(PipelineSummaryResponse::from)
                .toList();
    }

    @GetMapping("/{id}")
    public ResponseEntity<PipelineDetailResponse> get(@PathVariable Long id) {
        var snapshot = pipelineRuntimeQueryService.getRuntimeStatusSnapshot(id);
        return ResponseEntity.ok()
                .header(REVISION_HEADER, Long.toString(snapshot.pipeline().getEditRevision()))
                .body(PipelineDetailResponse.from(snapshot));
    }

    @GetMapping("/{id}/versions")
    public PipelineVersionsResponse versions(@PathVariable Long id) {
        return pipelineRuntimeQueryService.getVersions(id);
    }

    @GetMapping("/{id}/accepted-graph")
    public PipelineMonitorGraphResponse acceptedGraph(@PathVariable Long id) {
        return pipelineRuntimeQueryService.getAcceptedGraph(id);
    }

    @GetMapping("/{id}/monitor-graph")
    public PipelineMonitorGraphResponse monitorGraph(@PathVariable Long id) {
        return pipelineRuntimeQueryService.getMonitorGraph(id);
    }

    @GetMapping("/{id}/definition")
    public ResponseEntity<PipelineDefinitionResponse> definition(@PathVariable Long id, HttpServletRequest request) {
        boolean internal = InternalTokenFilter.isInternalReader(request);
        if (request.getQueryString() == null && request.getParameterMap().isEmpty()) {
            var definition = internal ? pipelineDefinitionService.getCoreDefinition(id, null)
                    : pipelineDefinitionService.getDefinition(id);
            return ResponseEntity.ok(PipelineDefinitionResponse.from(definition));
        }
        if (!internal) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN).build();
        }
        String[] ids = request.getParameterValues("deploymentId");
        if (request.getParameterMap().size() != 1 || ids == null || ids.length != 1 || ids[0].isBlank()) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.ok(PipelineDefinitionResponse.from(pipelineDefinitionService.getCoreDefinition(id, ids[0])));
    }

    @PostMapping("/{id}/run")
    public PipelineSummaryResponse run(@PathVariable Long id, @RequestBody(required = false) RunPipelineRequest request) {
        return PipelineSummaryResponse.from(pipelineExecutionService.run(id, request));
    }

    @PostMapping("/preview")
    public PipelinePreviewResponse preview(@RequestBody PipelinePreviewRequest request) {
        return pipelineExecutionService.preview(request);
    }

    @PostMapping("/{id}/stop")
    public PipelineSummaryResponse stop(@PathVariable Long id) {
        return PipelineSummaryResponse.from(pipelineExecutionService.stop(id));
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable Long id) {
        pipelineCrudService.delete(id);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/{id}/metrics")
    public PipelineMetrics metrics(@PathVariable Long id) {
        return pipelineRuntimeQueryService.getMetrics(id);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException exception) {
        return ResponseEntity.badRequest().body(Map.of("message", exception.getMessage()));
    }
}

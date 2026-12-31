package com.streamcraft.service.runtime.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.streamcraft.service.config.UiMessageService;
import com.streamcraft.service.pipeline.service.PipelineExecutionSnapshots;
import com.streamcraft.service.runtime.client.RuntimeTargetValidationGateway;
import com.streamcraft.service.runtime.client.StandaloneValidationResponse;
import com.streamcraft.service.runtime.model.FlinkAuthType;
import com.streamcraft.service.runtime.model.FlinkRuntimeTarget;
import com.streamcraft.service.runtime.persistence.FlinkRuntimeTargetRepository;
import com.streamcraft.service.runtime.web.SaveStandaloneRuntimeTargetRequest;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class TargetIdentityTests {
    private final FlinkRuntimeTargetRepository repo = mock(FlinkRuntimeTargetRepository.class);
    private final FlinkCredentialStore store = mock(FlinkCredentialStore.class);
    private final String url = "https://flink.invalid";
    private final FlinkRuntimeTargetService service;
    private FlinkRuntimeTarget current;

    TargetIdentityTests() {
        when(repo.findById(1L)).thenAnswer(i -> Optional.ofNullable(current));
        when(repo.save(any())).thenAnswer(i -> current = i.getArgument(0));
        when(repo.updateValidation(any())).thenReturn(1);
        var gateway = mock(RuntimeTargetValidationGateway.class);
        var healthy = new StandaloneValidationResponse(true, "CONNECTED", "ok", "2.2", 1, 2, 1);
        when(gateway.validateStandalone(any())).thenReturn(healthy);
        when(gateway.validateStandalone(any(), any())).thenReturn(healthy);
        service = new FlinkRuntimeTargetService(repo, gateway, UiMessageService.englishFallback(), store,
                mock(FlinkConnections.class));
    }

    @Test
    void resaveRefreshesHealthWithoutChangingTheIdentityOrRevivingAnOldOne() {
        var request = new SaveStandaloneRuntimeTargetRequest(url);
        var before = PipelineExecutionSnapshots.targetFingerprint(service.saveStandalone(request));
        service.testStandalone(new SaveStandaloneRuntimeTargetRequest(url + "/other"));
        verify(repo, never()).updateValidation(any());
        assertThat(PipelineExecutionSnapshots.targetFingerprint(service.saveStandalone(request))).isEqualTo(before);
        verify(repo).updateValidation(any());
        verify(repo).save(any());
        service.saveStandalone(new SaveStandaloneRuntimeTargetRequest(url + "/other"));
        assertThat(PipelineExecutionSnapshots.targetFingerprint(service.saveStandalone(request))).isNotEqualTo(before);
    }

    @Test
    void emptyTokenReusesCiphertextButExplicitReplacementRotatesEvenAtSameUrl() {
        var rotated = new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.BEARER, null, null, "new", List.of());
        when(store.encrypt(any(), any())).thenReturn("first", "second");
        when(store.decrypt(any())).thenReturn(java.util.Map.of("Authorization", "Bearer new"));
        var first = service.saveStandalone(rotated);
        var reused = service.saveStandalone(new SaveStandaloneRuntimeTargetRequest(url, FlinkAuthType.BEARER,
                null, null, "", List.of()));
        assertThat(reused.getEncryptedHeaders()).isEqualTo("first");
        assertThat(reused.getConnectionRevision()).isEqualTo(first.getConnectionRevision());
        assertThat(service.saveStandalone(rotated).getConnectionRevision()).isNotEqualTo(first.getConnectionRevision());
        assertThat(current.getEncryptedHeaders()).isEqualTo("second");
    }
}

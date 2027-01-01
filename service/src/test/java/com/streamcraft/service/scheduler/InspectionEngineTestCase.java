package com.streamcraft.service.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.streamcraft.service.ai.service.AssistantAccess;
import com.streamcraft.service.pipeline.persistence.PipelineRepository;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.dao.annotation.PersistenceExceptionTranslationPostProcessor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.jpa.vendor.HibernateJpaDialect;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@JdbcTest(properties = {"spring.datasource.url=jdbc:h2:mem:inspections;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver", "spring.datasource.hikari.maximum-pool-size=2"})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({InspectionStore.class, JacksonAutoConfiguration.class,
        PersistenceExceptionTranslationPostProcessor.class, HibernateJpaDialect.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class InspectionEngineTestCase {
    private static final String OWNER = "operator";
    private static final InspectionPlan DAILY = new InspectionPlan(InspectionPlan.Scope.PLATFORM, null,
            InspectionPlan.Frequency.DAILY, 9, 0, "Asia/Shanghai");
    private static final Instant DUE = Instant.parse("2026-03-02T01:00:00Z");
    private static final InspectionReport REPORT = new InspectionReport(DUE, "STORED", "UNAVAILABLE", 3, 0, null, null);
    @Autowired private InspectionStore store;
    @Autowired private JdbcTemplate jdbc;
    private final String id = UUID.randomUUID().toString();
    private final AssistantAccess access = mock(AssistantAccess.class);
    private final PipelineRepository pipelines = mock(PipelineRepository.class);
    private final InspectionEvidence evidence = mock(InspectionEvidence.class);
    private InspectionService service;

    @BeforeEach
    void setUp() {
        jdbc.update("delete from inspection_runs");
        jdbc.update("delete from inspection_schedules");
        when(access.enabled()).thenReturn(true);
        when(access.inspectionsEnabled()).thenReturn(true);
        when(access.currentAdmin(OWNER)).thenReturn(true);
        when(access.currentAdmin("other")).thenReturn(true);
        when(evidence.collect(DAILY)).thenAnswer(invocation -> {
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            return REPORT;
        });
        service = new InspectionService(store, access, pipelines, evidence);
    }

    @Test
    void coalescesMissedTimesAndRejectsDuplicateAndStaleCallbacks() {
        store.create(OWNER, id, DAILY, DUE);
        var stale = store.due(DUE).get(0);
        Instant now = DUE.plus(2, ChronoUnit.DAYS);
        service.dispatch(now);
        service.dispatch(now);
        assertThat(store.claimDue(stale, now)).isEmpty();
        var history = service.history(OWNER, id);
        assertThat(history).extracting(InspectionRun::status).containsExactly("COMPLETED", "SKIPPED", "SKIPPED");
        assertThat(history.get(0).dueAt()).isEqualTo(now);
        assertThat(history.get(0).report()).isEqualTo(REPORT);
        assertThat(service.list(OWNER).get(0).nextDue()).isEqualTo(now.plus(1, ChronoUnit.DAYS));
        verify(evidence).collect(DAILY);
    }

    @Test
    void manualReplayIsIndependentOfScheduledCursorAndOwnerBound() {
        var schedule = service.create(OWNER, id, DAILY);
        assertThat(service.create(OWNER, id, DAILY)).isEqualTo(schedule);
        String key = UUID.randomUUID().toString();
        var run = service.runNow(OWNER, id, 1, key);
        assertThat(run.manual()).isTrue();
        assertThat(service.runNow(OWNER, id, 1, key)).isEqualTo(run);
        assertThat(service.list(OWNER)).containsExactly(schedule);
        assertThat(service.list("other")).isEmpty();
        assertThatThrownBy(() -> service.detail("other", id, run.id())).isInstanceOf(NoSuchElementException.class);
        assertThatIllegalStateException().isThrownBy(() -> service.runNow(OWNER, id, 2, key));
        assertThatIllegalStateException().isThrownBy(() -> service.pause(OWNER, id, 2));
        verify(evidence).collect(DAILY);
    }

    @Test
    void staleChangesAndDifferentPreviewContentRemainConflictsWithJpaExceptionTranslation() {
        var changed = new InspectionPlan(InspectionPlan.Scope.PLATFORM, null,
                InspectionPlan.Frequency.DAILY, 10, 0, "Asia/Shanghai");
        service.create(OWNER, id, DAILY);
        var paused = service.pause(OWNER, id, 1);
        assertThatIllegalStateException().isThrownBy(() -> service.resume(OWNER, id, 1));
        assertThatIllegalStateException().isThrownBy(() -> service.create(OWNER, id, changed));
        assertThat(service.list(OWNER)).containsExactly(paused);
        assertThat(service.resume(OWNER, id, 2).revision()).isEqualTo(3);
    }

    @Test
    void pauseWhileCollectingFencesPublicationEvenIfResumedAndBlocksOverlap() {
        store.create(OWNER, id, DAILY, DUE);
        when(evidence.collect(DAILY)).thenAnswer(invocation -> {
            assertThatIllegalStateException().isThrownBy(() -> service.runNow(OWNER, id, 1, UUID.randomUUID().toString()));
            assertThat(service.pause(OWNER, id, 1).nextDue()).isNull();
            assertThatIllegalStateException().isThrownBy(() -> service.runNow(OWNER, id, 2, UUID.randomUUID().toString()));
            assertThat(service.resume(OWNER, id, 2).revision()).isEqualTo(3);
            return REPORT;
        });
        service.dispatch(DUE);
        assertThat(service.history(OWNER, id)).singleElement().satisfies(run -> {
            assertThat(run.status()).isEqualTo("CANCELLED");
            assertThat(run.report()).isNull();
        });
    }

    @Test
    void disabledWorkerAllowsAuthorizedHistoryButRejectsCommands() {
        store.create(OWNER, id, DAILY, DUE);
        when(access.inspectionsEnabled()).thenReturn(false);
        var disabled = service;
        disabled.dispatch(DUE);
        assertThat(disabled.history(OWNER, id)).isEmpty();
        assertThatThrownBy(() -> disabled.pause(OWNER, id, 1)).isInstanceOf(AccessDeniedException.class);
        when(access.currentAdmin(OWNER)).thenReturn(false);
        assertThatThrownBy(() -> disabled.history(OWNER, id)).isInstanceOf(AccessDeniedException.class);
        when(access.inspectionsEnabled()).thenReturn(true);
        service.dispatch(DUE);
        assertThat(store.history(id)).extracting(InspectionRun::status).containsExactly("REVOKED");
        verifyNoInteractions(evidence);
    }

    @Test
    void rechecksScopeAndRightsBeforePublishing() {
        var plan = new InspectionPlan(InspectionPlan.Scope.PIPELINE, 7L, InspectionPlan.Frequency.DAILY, 9, 0, null);
        assertThatThrownBy(() -> service.preview(OWNER, plan)).isInstanceOf(NoSuchElementException.class);
        store.create(OWNER, id, plan, DUE);
        service.dispatch(DUE);
        verifyNoInteractions(evidence);
        when(pipelines.existsById(7L)).thenReturn(true);
        when(evidence.collect(plan)).thenAnswer(invocation -> {
            when(access.currentAdmin(OWNER)).thenReturn(false);
            return REPORT;
        });
        service.dispatch(DUE.plus(1, ChronoUnit.DAYS));
        verify(evidence).collect(plan);
        assertThat(store.history(id)).extracting(InspectionRun::status).containsExactly("REVOKED", "REVOKED");
        assertThat(store.history(id)).allMatch(run -> run.report() == null);
    }

    @Test
    void retriesOnlyPublicationAndReleasesTheSlotAfterTransientFailure() {
        var failing = failingStore();
        doThrow(new TransientDataAccessResourceException("write failed")).doAnswer(delegatesTo(store))
                .when(failing).finish(any(), any(), any());
        service.dispatch(DUE);
        assertThat(store.history(id)).singleElement().satisfies(run -> {
            assertThat(run.status()).isEqualTo("COMPLETED");
            assertThat(run.report()).isEqualTo(REPORT);
        });
        assertThat(store.due(DUE.plus(1, ChronoUnit.DAYS))).hasSize(1);
        verify(evidence).collect(DAILY);
    }

    @Test
    void ownerRevokedAfterFailedCommitCannotPublishOnRetry() {
        var failing = failingStore();
        doAnswer(invocation -> {
            when(access.currentAdmin(OWNER)).thenReturn(false);
            throw new TransactionSystemException("commit failed");
        }).doAnswer(delegatesTo(store)).when(failing).finish(any(), any(), any());
        service.dispatch(DUE);
        assertThat(store.history(id)).singleElement().satisfies(run -> {
            assertThat(run.status()).isEqualTo("REVOKED");
            assertThat(run.report()).isNull();
        });
        verify(evidence).collect(DAILY);
    }

    @Test
    void persistentPublicationFailureStopsAfterOneRetryAndLeavesRecoveryToRestart() {
        var failing = failingStore();
        doThrow(new TransactionSystemException("commit failed")).when(failing).finish(any(), any(), any());
        service.dispatch(DUE);
        verify(failing, times(2)).finish(any(), any(), any());
        verify(evidence).collect(DAILY);
        assertThat(store.history(id)).extracting(InspectionRun::status).containsExactly("RUNNING");
        store.recover();
        assertThat(store.history(id)).extracting(InspectionRun::status).containsExactly("INTERRUPTED");
    }

    private InspectionStore failingStore() {
        store.create(OWNER, id, DAILY, DUE);
        var failing = mock(InspectionStore.class, delegatesTo(store));
        service = new InspectionService(failing, access, pipelines, evidence);
        return failing;
    }

    @Test
    void quartzRestartRetainsInterruptedOccurrenceAndExecutesTheNextOneOnce() throws Exception {
        Instant next = DAILY.next(Instant.now());
        Instant first = next.minus(2, ChronoUnit.DAYS);
        store.create(OWNER, id, DAILY, first);
        var interrupted = store.claimDue(store.due(first).get(0), first).orElseThrow();
        var scheduler = new InspectionScheduler(store, service);
        scheduler.recover();
        try {
            scheduler.start();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(store.history(id)).extracting(InspectionRun::status)
                            .containsExactly("COMPLETED", "INTERRUPTED"));
        } finally {
            scheduler.stop();
        }
        store.finish(interrupted, "COMPLETED", REPORT);
        assertThat(store.detail(id, interrupted.id()).report()).isNull();
        assertThat(store.owned(OWNER, id).nextDue()).isEqualTo(next);
        verify(evidence).collect(DAILY);
    }
}

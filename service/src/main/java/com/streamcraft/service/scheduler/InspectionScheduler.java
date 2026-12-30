package com.streamcraft.service.scheduler;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.Properties;
import java.util.UUID;
import org.quartz.Job;
import org.quartz.JobBuilder;
import org.quartz.JobExecutionContext;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.TriggerBuilder;
import org.quartz.impl.StdSchedulerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/** One Quartz wake-up for all schedules. Restart and live edits use the same durable due cursor. */
@Component
@ConditionalOnProperty(name = {"streamcraft.ai.enabled", "streamcraft.ai.inspections.enabled"}, havingValue = "true")
class InspectionScheduler implements Job {
    private final InspectionStore store;
    private final InspectionService inspections;
    private Scheduler scheduler;

    InspectionScheduler(InspectionStore store, InspectionService inspections) {
        this.store = store;
        this.inspections = inspections;
    }

    @PostConstruct
    void recover() {
        store.recover();
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() throws SchedulerException {
        var properties = new Properties();
        properties.setProperty("org.quartz.scheduler.instanceName", "inspections-" + UUID.randomUUID());
        properties.setProperty("org.quartz.threadPool.threadCount", "1");
        properties.setProperty("org.quartz.threadPool.class", "org.quartz.simpl.SimpleThreadPool");
        properties.setProperty("org.quartz.jobStore.class", "org.quartz.simpl.RAMJobStore");
        scheduler = new StdSchedulerFactory(properties).getScheduler();
        scheduler.setJobFactory((bundle, instance) -> this);
        scheduler.scheduleJob(JobBuilder.newJob(InspectionScheduler.class).build(), TriggerBuilder.newTrigger()
                .startNow().withSchedule(SimpleScheduleBuilder.repeatSecondlyForever(5)
                        .withMisfireHandlingInstructionNextWithExistingCount()).build());
        scheduler.start();
    }

    @Override
    public void execute(JobExecutionContext context) {
        inspections.dispatch(Instant.now());
    }

    @PreDestroy
    void stop() throws SchedulerException {
        if (scheduler != null) scheduler.shutdown(true);
    }
}

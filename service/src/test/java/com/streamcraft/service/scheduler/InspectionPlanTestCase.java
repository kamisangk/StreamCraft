package com.streamcraft.service.scheduler;

import static com.streamcraft.service.scheduler.InspectionPlan.Frequency.*;
import static com.streamcraft.service.scheduler.InspectionPlan.Scope.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class InspectionPlanTestCase {
    @Test
    void shanghaiPreviewIsStrictlyFutureAndWeekdaysSkipTheWeekend() {
        var daily = new InspectionPlan(PLATFORM, null, DAILY, 9, 0, null);
        assertThat(daily.zone()).isEqualTo("Asia/Shanghai");
        var friday = Instant.parse("2026-01-02T01:00:00Z");
        assertThat(daily.nextThree(friday)).containsExactly(
                Instant.parse("2026-01-03T01:00:00Z"), Instant.parse("2026-01-04T01:00:00Z"),
                Instant.parse("2026-01-05T01:00:00Z"));
        var weekdays = new InspectionPlan(PIPELINE, 3L, WEEKDAYS, 9, 0, "Asia/Shanghai");
        assertThat(weekdays.next(friday)).isEqualTo("2026-01-05T01:00:00Z");
    }

    @Test
    void skipSpringGapAndFireOnlyOnceDuringFallOverlap() {
        var daily = new InspectionPlan(PLATFORM, null, DAILY, 2, 30, "America/New_York");
        assertThat(daily.next(Instant.parse("2026-03-08T03:00:00Z"))).isEqualTo("2026-03-09T06:30:00Z");
        var hourly = new InspectionPlan(PLATFORM, null, HOURLY, null, 30, "America/New_York");
        assertThat(hourly.nextThree(Instant.parse("2026-11-01T04:30:00Z"))).containsExactly(
                Instant.parse("2026-11-01T05:30:00Z"), Instant.parse("2026-11-01T07:30:00Z"),
                Instant.parse("2026-11-01T08:30:00Z"));
    }

    @Test
    void rejectContradictoryOrInvalidPlans() {
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PLATFORM, 3L, DAILY, 9, 0, null));
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PIPELINE, null, DAILY, 9, 0, null));
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PIPELINE, 0L, DAILY, 9, 0, null));
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PLATFORM, null, DAILY, 24, 0, null));
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PLATFORM, null, HOURLY, 9, 0, null));
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PLATFORM, null, DAILY, 9, 60, null));
        assertThatIllegalArgumentException().isThrownBy(() -> new InspectionPlan(PLATFORM, null, DAILY, 9, 0, "+03"));
    }
}

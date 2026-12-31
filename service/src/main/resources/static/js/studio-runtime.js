// A stored result (including legacy lastRunStatus) cannot authorize a live action.
function runtimeCategory(item) {
    switch (item?.runtimeState) {
        case "RUNNING": case "FAILED": case "NOT_RUN": case "VERIFYING": return item.runtimeState;
        case "CANCELED": case "FINISHED": case "STOPPED": return "STOPPED";
        case "CREATED": case "INITIALIZING": case "CANCELLING": case "CANCELING":
        case "RESTARTING": case "RECONCILING": case "FAILING": case "SUSPENDED":
            return "TRANSITION";
        default: return "UNKNOWN";
    }
}

function runtimeLabel(item) {
    const labels = {
        RUNNING: t("pipelines.status.running", "Running"),
        STOPPED: t("pipelines.status.stopped", "Stopped"),
        FAILED: t("pipelines.status.failed", "Failed"),
        NOT_RUN: t("studio.live.draft", "Not run"),
        VERIFYING: t("studio.live.verifying", "Verifying"),
        TRANSITION: t("studio.live.transition", "In transition"),
        UNKNOWN: t("studio.status.unknown", "Unknown status")
    };
    const category = runtimeCategory(item);
    return ["TRANSITION", "STOPPED"].includes(category)
        ? labels[category] + " · " + item.runtimeState : labels[category];
}

function runtimeReasonText(reason) {
    if (!reason || reason === "OK") return "";
    return t("studio.live.reason." + reason, t("studio.live.unavailable", "Evidence unavailable. Check the original job and target."));
}

function runtimeObservation(item) {
    const time = item?.observedAt && new Date(item.observedAt);
    return [runtimeReasonText(item?.runtimeReason), time && Number.isFinite(time.getTime())
        ? t("studio.live.observed", "Observed {0}", [time.toLocaleString(window.StreamCraftI18n?.locale)]) : ""].filter(Boolean).join(" · ");
}

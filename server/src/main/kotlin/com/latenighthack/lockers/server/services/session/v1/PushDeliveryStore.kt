package com.latenighthack.lockers.server.services.session.v1

import com.latenighthack.lockers.server.tools.QueueMetrics
import com.latenighthack.ktstore.Database
import com.latenighthack.lockers.server.services.room.v1.DeliveryOutboxStore
import com.latenighthack.lockers.server.tools.CleanupSlot
import com.latenighthack.lockers.server.tools.InProcessWakeSource
import com.latenighthack.lockers.server.tools.WakeSource

/** Separate durable queue so a slow push gateway cannot hold up the next room event. */
class PushDeliveryStore(
    delegate: Database,
    metrics: QueueMetrics? = null,
    wakes: WakeSource = InProcessWakeSource(),
    cleanupSlot: CleanupSlot = CleanupSlot.DEFAULT,
) {
    val outbox = DeliveryOutboxStore(delegate, "push_delivery", metrics = metrics, wakes = wakes,
        cleanupSlot = cleanupSlot)
}

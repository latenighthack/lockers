package com.latenighthack.lockers.connector

import com.latenighthack.ktstore.InMemoryKeyValueStoreDelegate
import com.latenighthack.ktstore.KeyValueStore
import com.latenighthack.ktstore.TransactionMode
import com.latenighthack.lockers.common.v1.Event
import com.latenighthack.lockers.common.v1.EventId
import com.latenighthack.lockers.common.v1.Notification
import com.latenighthack.lockers.common.v1.Payload
import com.latenighthack.lockers.common.v1.RoomId
import com.latenighthack.lockers.common.v1.SessionId
import com.latenighthack.lockers.connector.internal.LockerStoreImpl
import com.latenighthack.lockers.connector.storage.v1.StoredLocker
import com.latenighthack.lockers.connector.storage.v1.StoredSubscription
import com.latenighthack.lockers.connector.storage.v1.StoredAck
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import com.latenighthack.lockers.connector.internal.ConnectorJournalEntry
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The storage half of an account clear, on every platform's in-memory store. */
class AccountStateWipeTest {
    private fun event(id: Int) = Event(roomId = RoomId(byteArrayOf(1)), eventId = EventId(byteArrayOf(id.toByte())),
        notification = Notification(payload = Payload(byteArrayOf(id.toByte()))))

    @Test fun clearLocalStateEmptiesEveryConnectorStoreAndKeyButNothingElse() = runTest {
        val database = ConnectorStorage.inMemory(); database.open()
        val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
        try {
            val sessions = SessionStoreImpl(values, database).also { it.prepare() }
            sessions.updateSessionId(SessionId(byteArrayOf(5))); sessions.updateNextSequenceBytes(byteArrayOf(6))
            sessions.receive(event(1)) { true }
            sessions.clearAck(StoredAck(byteArrayOf(1), byteArrayOf(1)))
            sessions.receive(event(2)) { true }
            SubscriptionStoreImpl(database).also { it.prepare() }
                .updateSubscription(StoredSubscription(roomIdRawValue = byteArrayOf(1)))
            LockerStoreImpl(database).saveLocker(StoredLocker(roomIdRawValue = byteArrayOf(1),
                lockerIdRawValue = byteArrayOf(2), lockerKeyspace = 3, lockerPayload = byteArrayOf(7), version = 1))
            values.save("app_owned", byteArrayOf(9)) { it }
            assertTrue(rows(database) > 0)

            LockersClient.clearLocalState(database, values)
            assertEquals(0, rows(database))
            assertNull(values.get("session_id") { it }); assertNull(values.get("next_sequence_bytes") { it })
            assertContentEquals(byteArrayOf(9), values.get("app_owned") { it })
            assertFalse(ConnectorStateWipe.isPending(values))
            // A fresh journal: the next account's first entry is cursor 1.
            val next = SessionStoreImpl(values, database).also { it.prepare() }
            next.receive(event(3)) { true }
            assertEquals(listOf(1L), withTimeout(5_000) { next.eventsAfter(0).toListUntilIdle() })
            LockersClient.clearLocalState(database, values)  // idempotent
            assertEquals(0, rows(database))
        } finally { database.close() }
    }

    @Test fun aRecordedClearIsFinishedBeforeAnythingIsRead() = runTest {
        val database = ConnectorStorage.inMemory(); database.open()
        val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
        try {
            SessionStoreImpl(values, database).also { it.prepare() }.receive(event(1)) { true }
            ConnectorStateWipe.begin(values)
            ConnectorStateWipe.recover(database, values)
            assertEquals(0, rows(database))
            assertFalse(ConnectorStateWipe.isPending(values))
        } finally { database.close() }
    }

    @Test fun aRetiredJournalHandleNeverEmitsAgain() = runTest {
        val database = ConnectorStorage.inMemory(); database.open()
        val values = KeyValueStore(InMemoryKeyValueStoreDelegate())
        try {
            val sessions = SessionStoreImpl(values, database).also { it.prepare() }
            sessions.receive(event(1)) { true }
            val live = async(start = CoroutineStart.UNDISPATCHED) { sessions.liveEvents().toList() }
            sessions.retire()
            assertTrue(withTimeout(5_000) { live.await() }.isEmpty(), "A live reader completes on retirement")
            assertTrue(sessions.eventsAfter(0).toList().isEmpty(), "A reader started afterwards emits nothing")
            assertTrue(sessions.durableEvents("consumer").toList().isEmpty())
        } finally { database.close() }
    }

    private suspend fun Flow<ConnectorJournalEntry>.toListUntilIdle(): List<Long> {
        val cursors = mutableListOf<Long>()
        kotlinx.coroutines.withTimeoutOrNull(1_500) { collect { cursors += it.cursor } }
        return cursors
    }

    private suspend fun rows(database: com.latenighthack.ktstore.Database): Int {
        val declared = database.configuration.stores.map { it.name }.toSet()
        var total = 0
        for (store in ConnectorStateWipe.storeNames.filter { it in declared }) {
            total += database.transaction(setOf(store), TransactionMode.READ_ONLY) { getAll(store).size }
        }
        return total
    }
}

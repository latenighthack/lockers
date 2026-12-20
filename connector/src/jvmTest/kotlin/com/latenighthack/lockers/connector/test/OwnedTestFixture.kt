package com.latenighthack.lockers.connector.test

import com.latenighthack.ktbuf.net.RpcClient
import com.latenighthack.ktbuf.rpc.HttpRpcClient
import com.latenighthack.ktbuf.test.server.TestServer
import com.latenighthack.ktstore.*
import com.latenighthack.lockers.common.v1.Version
import com.latenighthack.lockers.connector.*
import com.latenighthack.lockers.observability.LockersTelemetry
import io.ktor.server.application.Application
import kotlinx.coroutines.*
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlin.coroutines.*

private class FixtureResources : AbstractCoroutineContextElement(Key) {
    companion object Key : CoroutineContext.Key<FixtureResources>
    private val mutex = Mutex()
    private val cleanup = mutableListOf<suspend () -> Unit>()
    private val databases = mutableListOf<Database>()
    suspend fun own(client: LockersClient, database: Database) = mutex.withLock {
        cleanup += { client.closeAndJoin() }
        if (databases.none { it === database }) databases += database
    }
    suspend fun own(stream: Stream) = mutex.withLock { cleanup += { stream.closeAndJoin() } }
    suspend fun closeAndJoin() = withContext(NonCancellable) {
        val resources = mutex.withLock { (cleanup.asReversed().toList() to databases.toList()).also { cleanup.clear(); databases.clear() } }
        var failed: Throwable? = null
        suspend fun close(action: suspend () -> Unit) { try { action() } catch (failure: Throwable) { if (failed == null) failed = failure else failed.addSuppressed(failure) } }
        resources.first.forEach { close(it) }
        resources.second.forEach { db -> close { db.close() } }
        failed?.let { throw it }
    }
}

private val transports = java.util.concurrent.ConcurrentHashMap<TestServer, HttpRpcClient>()
/** One transport per fixture, owned by its host rather than allocated on each property access. */
internal val TestServer.ownedRpcClient: RpcClient get() = requireNotNull(transports[this]) { "Test transport requires an owned fixture" }

/** Failure-safe external lifecycle: clients, HTTP transport, then server application. */
internal fun <T> runOwnedTestWithServer(
    extensions: suspend Application.() -> T? = { null },
    /** Non-null marks a test that needs in-process server internals; it is skipped when LOCKERS_TEST_SERVER=go. */
    kotlinOnly: String? = null,
    /** Extra `lockersd` flags for this test (go mode only; ignored for the in-process Kotlin server). */
    goArgs: List<String> = emptyList(),
    runner: suspend CoroutineScope.(server: TestServer, context: T?) -> Unit,
) {
    if (kotlinOnly != null) assumeKotlinServer(kotlinOnly)
    val external = if (TestServerMode.isGo) ExternalServerProcess.start(callingTestName(), goArgs) else null
    try { runOwnedTest(external, extensions, runner) } finally { external?.stop() }
}

/** Name of the test method that called the fixture (first non-fixture frame), for per-test server logs. */
private fun callingTestName(): String {
    val frame = Thread.currentThread().stackTrace.firstOrNull {
        it.className.startsWith("com.latenighthack.lockers.connector.test.") &&
            !it.className.contains("OwnedTestFixtureKt") && !it.className.contains("ExternalServer")
    }
    return frame?.let { it.className.substringAfterLast('.') + "." + it.methodName } ?: "unknown"
}

/** `TestServer.port` is read-only outside ktbuf; in go mode the (never started) object only carries the port for `serverUrl`. */
private fun TestServer.pointAt(port: Int) {
    TestServer::class.java.getDeclaredField("port").apply { isAccessible = true }.setInt(this, port)
}

private fun <T> runOwnedTest(
    external: ExternalServerProcess?,
    extensions: suspend Application.() -> T?,
    runner: suspend CoroutineScope.(server: TestServer, context: T?) -> Unit,
) = runTest {
    val server = TestServer()
    val resources = FixtureResources()
    var context: T? = null
    var failure: Throwable? = null
    try {
        if (external != null) {
            // ktbuf's HttpRpcClient wants a schemeless host:port, like TestServer.serverUrl.
            server.pointAt(external.hostPort.substringAfterLast(':').toInt())
            transports[server] = HttpRpcClient(external.hostPort)
        } else {
            server.start { context = extensions() }
            transports[server] = HttpRpcClient(server.serverUrl)
        }
        withContext(resources) {
            val runnerJob = currentCoroutineContext()[Job]!!
            var runnerFailure: Throwable? = null
            try { runner.invoke(CoroutineScope(currentCoroutineContext()), server, context) }
            catch (error: Throwable) { runnerFailure = error }
            finally {
                withContext(NonCancellable) { runnerJob.children.toList().forEach { it.cancelAndJoin() } }
                try { resources.closeAndJoin() }
                catch (cleanup: Throwable) { if (runnerFailure == null) runnerFailure = cleanup else runnerFailure.addSuppressed(cleanup) }
            }
            runnerFailure?.let { throw it }
        }
    } catch (error: Throwable) { failure = error }
    finally { withContext(NonCancellable) {
        suspend fun close(action: suspend () -> Unit) {
            try { action() } catch (cleanup: Throwable) {
                val prior = failure
                if (prior != null) prior.addSuppressed(cleanup)
                else failure = cleanup
            }
        }
        close { resources.closeAndJoin() }
        close { transports.remove(server)?.closeAndJoin() }
        if (external == null) close { server.stop() }
    } }
    failure?.let { throw it }

}

internal suspend fun createOwnedTestClient(
    rpcClient: RpcClient, database: Database, keyValueStore: KeyValueStore,
    keySource: AuthenticationKeySource, appVersion: Version, lockKeySource: LockKeySource? = null,
    codecs: NotificationCodecs = NotificationCodecs.identity(), telemetry: LockersTelemetry = LockersTelemetry.NONE,
    coroutineContext: CoroutineContext = Dispatchers.Default,
    broadcastCodecs: BroadcastCodecs = BroadcastCodecs.identity(), retentionPolicy: ConnectorRetentionPolicy = ConnectorRetentionPolicy(),
    readAuthority: RoomReadAuthority? = null,
): LockersClient = LockersClient.create(rpcClient, database, keyValueStore, keySource, appVersion, lockKeySource, codecs, telemetry,
    coroutineContext, broadcastCodecs, retentionPolicy, readAuthority = readAuthority).also { currentCoroutineContext()[FixtureResources]?.own(it, database) }

internal suspend fun createOwnedTestStream(
    rpcClient: RpcClient, keySource: AuthenticationKeySource, sessionStore: SessionStore,
    subscriptionStore: SubscriptionStore, appVersion: Version,
    telemetry: LockersTelemetry = LockersTelemetry.NONE, coroutineContext: CoroutineContext = Dispatchers.Default,
    heartbeatIntervalMillis: Long = Stream.PING_TIMEOUT, heartbeatTimeoutMillis: Long = 2 * Stream.PING_TIMEOUT,
    clock: kotlinx.datetime.Clock = kotlinx.datetime.Clock.System,
): Stream = Stream(rpcClient, keySource, sessionStore, subscriptionStore, appVersion, telemetry, coroutineContext,
    heartbeatIntervalMillis, heartbeatTimeoutMillis, clock = clock)
    .also { currentCoroutineContext()[FixtureResources]?.own(it) }

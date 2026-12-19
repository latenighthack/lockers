package com.latenighthack.lockers.connector.test

import org.junit.Assume
import java.io.File
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/**
 * Selects which server implementation the connector's JVM integration tests talk to.
 *
 * `LOCKERS_TEST_SERVER` (env var or system property, system property wins): `kotlin` (default,
 * in-process Ktor server) or `go` (a fresh `lockersd` child process per fixture).
 *
 * Go mode knobs: `LOCKERS_GO_BIN` (default `<repo>/go/bin/lockersd`), `LOCKERS_GO_STORAGE`
 * (default `memory`), `LOCKERS_GO_ARGS` (extra whitespace-separated flags), `LOCKERS_GO_LOG_DIR`
 * (default `build/lockersd-logs`), `LOCKERS_REPO_ROOT` (set by Gradle).
 */
internal object TestServerMode {
    private fun setting(name: String): String? =
        (System.getProperty(name.lowercase().replace('_', '.')) ?: System.getenv(name))?.takeIf { it.isNotBlank() }

    val mode: String = (setting("LOCKERS_TEST_SERVER") ?: "kotlin").lowercase().also {
        require(it == "kotlin" || it == "go") { "LOCKERS_TEST_SERVER must be 'kotlin' or 'go', was '$it'" }
    }
    val isGo: Boolean get() = mode == "go"

    internal fun value(name: String): String? = setting(name)
}

/**
 * Skips (JUnit assumption) the current test when running against the Go server. Use for tests that
 * reach into server internals (ServerCore, server storage, injected push providers/agents...).
 * Must be called from the test thread before entering `runTest`; `runOwnedTestWithServer(kotlinOnly = ...)` does so.
 */
internal fun assumeKotlinServer(reason: String) {
    Assume.assumeTrue("Kotlin-only (needs in-process server internals): $reason", !TestServerMode.isGo)
}

/** Skips the current test unless it runs against the Go server (`LOCKERS_TEST_SERVER=go`): Go-only server features. */
internal fun assumeGoServer(reason: String) {
    Assume.assumeTrue("Go-only server feature: $reason", TestServerMode.isGo)
}

/** A `lockersd` child process owned by one fixture. */
internal class ExternalServerProcess private constructor(private val process: Process, val hostPort: String) {
    fun stop() {
        if (!process.isAlive) return
        process.destroy() // SIGTERM
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
            process.destroyForcibly() // SIGKILL
            process.waitFor(5, TimeUnit.SECONDS)
        }
    }

    companion object {
        fun start(testName: String, testArgs: List<String> = emptyList()): ExternalServerProcess {
            val repoRoot = File(TestServerMode.value("LOCKERS_REPO_ROOT") ?: "..").absoluteFile
            val bin = TestServerMode.value("LOCKERS_GO_BIN") ?: File(repoRoot, "go/bin/lockersd").path
            require(File(bin).canExecute()) { "Go server binary not found/executable: $bin (set LOCKERS_GO_BIN)" }
            val storage = TestServerMode.value("LOCKERS_GO_STORAGE") ?: "memory"
            val extra = TestServerMode.value("LOCKERS_GO_ARGS")?.trim()?.split(Regex("\\s+"))?.filter { it.isNotEmpty() } ?: emptyList()
            val logDir = File(TestServerMode.value("LOCKERS_GO_LOG_DIR") ?: "build/lockersd-logs").absoluteFile.also { it.mkdirs() }
            val safe = testName.replace(Regex("[^A-Za-z0-9._-]+"), "_").take(150)
            val log = File(logDir, "$safe.log")
            val stdoutLog = File(logDir, "$safe.stdout.log")

            val process = ProcessBuilder(listOf(bin, "--listen", "127.0.0.1:0", "--storage", storage) + extra + testArgs)
                .redirectError(ProcessBuilder.Redirect.to(log))
                .start()
            val listening = CompletableFuture<String>()
            Thread({
                try {
                    stdoutLog.bufferedWriter().use { out ->
                        process.inputStream.bufferedReader().forEachLine { line ->
                            out.appendLine(line); out.flush()
                            if (!listening.isDone && line.startsWith("LISTENING ")) listening.complete(line.removePrefix("LISTENING ").trim())
                        }
                    }
                } finally { listening.completeExceptionally(IllegalStateException("lockersd exited before printing LISTENING; see $log")) }
            }, "lockersd-stdout-$safe").apply { isDaemon = true }.start()

            val hostPort = try { listening.get(30, TimeUnit.SECONDS) }
            catch (failure: Throwable) {
                process.destroyForcibly()
                throw IllegalStateException("lockersd did not report LISTENING within 30s (log: $log)", failure)
            }
            return ExternalServerProcess(process, hostPort)
        }
    }
}

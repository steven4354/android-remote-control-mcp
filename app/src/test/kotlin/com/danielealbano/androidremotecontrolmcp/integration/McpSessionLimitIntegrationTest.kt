package com.danielealbano.androidremotecontrolmcp.integration

import com.danielealbano.androidremotecontrolmcp.mcp.MCP_SESSION_ID_HEADER
import com.danielealbano.androidremotecontrolmcp.mcp.McpSessionLimits
import com.danielealbano.androidremotecontrolmcp.mcp.installMcpBasePlugins
import com.danielealbano.androidremotecontrolmcp.mcp.mcpStreamableHttp
import io.ktor.client.request.delete
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import io.modelcontextprotocol.kotlin.sdk.server.Server
import io.modelcontextprotocol.kotlin.sdk.server.ServerOptions
import io.modelcontextprotocol.kotlin.sdk.server.ServerSession
import io.modelcontextprotocol.kotlin.sdk.types.CallToolResult
import io.modelcontextprotocol.kotlin.sdk.types.Implementation
import io.modelcontextprotocol.kotlin.sdk.types.LATEST_PROTOCOL_VERSION
import io.modelcontextprotocol.kotlin.sdk.types.ServerCapabilities
import io.modelcontextprotocol.kotlin.sdk.types.TextContent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.lang.ref.WeakReference
import java.util.concurrent.atomic.AtomicLong

@DisplayName("MCP session limit integration tests")
class McpSessionLimitIntegrationTest {
    private val clock = AtomicLong(0)
    private val toolEntered = CompletableDeferred<Unit>()
    private val toolRelease = CompletableDeferred<Unit>()
    private lateinit var sdkServer: Server

    @BeforeEach
    fun setUp() {
        McpIntegrationTestHelper.mockAndroidLog()
        sdkServer =
            Server(
                serverInfo = Implementation(name = "session-limit-test", version = "test"),
                options =
                    ServerOptions(
                        capabilities = ServerCapabilities(tools = ServerCapabilities.Tools(listChanged = false)),
                    ),
            )
        sdkServer.addTool(name = BLOCKING_TOOL, description = "Waits until the test releases it") {
            toolEntered.complete(Unit)
            toolRelease.await()
            CallToolResult(content = listOf(TextContent("released")))
        }
        sdkServer.addTool(name = CANCELLING_TOOL, description = "Cancels the request it runs in") {
            currentCoroutineContext().job.cancel()
            awaitCancellation()
        }
    }

    @AfterEach
    fun tearDown() {
        McpIntegrationTestHelper.unmockAndroidLog()
    }

    private suspend fun withSessionLimitApp(
        limits: McpSessionLimits,
        testBlock: suspend ApplicationTestBuilder.() -> Unit,
    ) {
        testApplication {
            application {
                installMcpBasePlugins { bearerTokenEnabled = false }
                mcpStreamableHttp(sessionLimits = limits) { sdkServer }
            }
            testBlock()
        }
    }

    private fun fakeClockLimits(maxSessions: Int) = McpSessionLimits(maxSessions = maxSessions, clock = clock::get)

    /** Default limit and idle timeout, fake clock, and a short cleanup interval so expiry shows up quickly. */
    private fun idleExpiryLimits() = McpSessionLimits(clock = clock::get, cleanupIntervalMs = CLEANUP_INTERVAL_MS)

    /** Lets several cleanup passes run, in real time. */
    private suspend fun letCleanupRun() {
        withContext(Dispatchers.Default) { delay(CLEANUP_INTERVAL_MS * CLEANUP_PASSES) }
    }

    /** Sends `initialize` without a session id and returns the new session id. */
    private suspend fun ApplicationTestBuilder.initialize(): String {
        val response =
            client.post("/mcp") {
                mcpHeaders(sessionId = null)
                setBody(
                    """{"jsonrpc":"2.0","id":1,"method":"initialize","params":{""" +
                        """"protocolVersion":"$LATEST_PROTOCOL_VERSION","capabilities":{},""" +
                        """"clientInfo":{"name":"test-client","version":"1.0.0"}}}""",
                )
            }
        assertEquals(HttpStatusCode.OK, response.status)
        return checkNotNull(response.headers[MCP_SESSION_ID_HEADER]) { "initialize returned no session id" }
    }

    /** Sends a `ping` request on [sessionId] and returns the HTTP status. */
    private suspend fun ApplicationTestBuilder.ping(sessionId: String?): HttpStatusCode =
        postRequest(sessionId, """{"jsonrpc":"2.0","id":2,"method":"ping"}""")

    private suspend fun ApplicationTestBuilder.postRequest(
        sessionId: String?,
        body: String,
    ): HttpStatusCode =
        client
            .post("/mcp") {
                mcpHeaders(sessionId)
                setBody(body)
            }.status

    private fun io.ktor.client.request.HttpRequestBuilder.mcpHeaders(sessionId: String?) {
        header(HttpHeaders.Accept, "${ContentType.Application.Json}, ${ContentType.Text.EventStream}")
        contentType(ContentType.Application.Json)
        sessionId?.let { header(MCP_SESSION_ID_HEADER, it) }
    }

    /** Returns a weak reference to the only session of the SDK server, holding no strong reference to it. */
    private fun onlySdkSessionRef(): WeakReference<ServerSession> = WeakReference(sdkServer.sessions.values.single())

    /** Waits in real time (evicted transports close asynchronously) until the SDK server holds [count] sessions. */
    private suspend fun awaitServerSessionCount(count: Int) {
        withContext(Dispatchers.Default) {
            withTimeout(AWAIT_TIMEOUT_MS) {
                while (sdkServer.sessions.size != count) delay(POLL_INTERVAL_MS)
            }
        }
    }

    @Test
    fun `initialize at the session limit succeeds instead of being refused`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 2)) {
                val first = initialize()
                clock.set(10)
                val second = initialize()
                clock.set(20)

                val third = initialize()

                assertEquals(HttpStatusCode.OK, ping(third))
                assertEquals(HttpStatusCode.OK, ping(second))
                assertEquals(HttpStatusCode.NotFound, ping(first))
            }
        }

    @Test
    fun `eviction picks the least recently active session, not the oldest created`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 2)) {
                val oldestButActive = initialize()
                clock.set(10)
                val newerButIdle = initialize()
                clock.set(20)
                assertEquals(HttpStatusCode.OK, ping(oldestButActive))
                clock.set(30)

                val newest = initialize()

                assertEquals(HttpStatusCode.NotFound, ping(newerButIdle))
                assertEquals(HttpStatusCode.OK, ping(oldestButActive))
                assertEquals(HttpStatusCode.OK, ping(newest))
            }
        }

    @Test
    fun `evicted session id gets 404 on POST and DELETE and its SDK session is closed`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 1)) {
                val evicted = initialize()
                clock.set(10)
                initialize()
                awaitServerSessionCount(1)

                assertEquals(HttpStatusCode.NotFound, ping(evicted))
                val deleteResponse = client.delete("/mcp") { header(MCP_SESSION_ID_HEADER, evicted) }
                assertEquals(HttpStatusCode.NotFound, deleteResponse.status)
            }
        }

    @Test
    fun `deleted session frees its slot so no other session is evicted`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 2)) {
                val deleted = initialize()
                clock.set(10)
                val kept = initialize()
                clock.set(20)
                val deleteResponse = client.delete("/mcp") { header(MCP_SESSION_ID_HEADER, deleted) }
                assertEquals(HttpStatusCode.OK, deleteResponse.status)

                val added = initialize()

                assertEquals(HttpStatusCode.OK, ping(kept))
                assertEquals(HttpStatusCode.OK, ping(added))
                assertEquals(HttpStatusCode.NotFound, ping(deleted))
            }
        }

    @Test
    fun `requests that never initialize a session take no slot and leave no SDK session`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 2)) {
                repeat(REJECTED_REQUESTS) { assertEquals(HttpStatusCode.BadRequest, ping(sessionId = null)) }
                val notAcceptable = client.post("/mcp") { contentType(ContentType.Application.Json) }
                assertEquals(HttpStatusCode.NotAcceptable, notAcceptable.status)
                val first = initialize()
                clock.set(10)

                val second = initialize()

                assertEquals(HttpStatusCode.OK, ping(first))
                assertEquals(HttpStatusCode.OK, ping(second))
                assertEquals(2, sdkServer.sessions.size)
            }
        }

    @Test
    fun `a deleted session is not retained in memory`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 2)) {
                val sessionId = initialize()
                val sessionRef = onlySdkSessionRef()
                val deleteResponse = client.delete("/mcp") { header(MCP_SESSION_ID_HEADER, sessionId) }
                assertEquals(HttpStatusCode.OK, deleteResponse.status)
                awaitServerSessionCount(0)

                withContext(Dispatchers.Default) {
                    withTimeout(AWAIT_TIMEOUT_MS) {
                        while (sessionRef.get() != null) {
                            System.gc()
                            delay(POLL_INTERVAL_MS)
                        }
                    }
                }
            }
        }

    @Test
    fun `a request that ends by cancellation frees its session for eviction`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 1)) {
                val cancelled = initialize()
                runCatching {
                    postRequest(
                        cancelled,
                        """{"jsonrpc":"2.0","id":3,"method":"tools/call",""" +
                            """"params":{"name":"$CANCELLING_TOOL","arguments":{}}}""",
                    )
                }
                clock.set(10)

                val replacement = initialize()

                assertEquals(HttpStatusCode.NotFound, ping(cancelled))
                assertEquals(HttpStatusCode.OK, ping(replacement))
            }
        }

    @Test
    fun `concurrent initializes beyond the limit all succeed and one more initialize leaves exactly the limit`() =
        runTest {
            val maxSessions = 3
            val tickingClock = AtomicLong(0)
            withSessionLimitApp(McpSessionLimits(maxSessions = maxSessions, clock = tickingClock::incrementAndGet)) {
                val burst =
                    withContext(Dispatchers.Default) {
                        coroutineScope { List(CONCURRENT_INITIALIZES) { async { initialize() } }.awaitAll() }
                    }

                val last = initialize()

                awaitServerSessionCount(maxSessions)
                val sessionIds = burst + last
                assertEquals(CONCURRENT_INITIALIZES + 1, sessionIds.toSet().size)
                assertEquals(maxSessions, sessionIds.count { ping(it) == HttpStatusCode.OK })
                assertEquals(HttpStatusCode.OK, ping(last))
            }
        }

    @Test
    fun `session with a request in flight is not evicted and the limit is restored once it is idle`() =
        runTest {
            withSessionLimitApp(fakeClockLimits(maxSessions = 1)) {
                val busy = initialize()
                val inFlight =
                    async(Dispatchers.Default) {
                        postRequest(
                            busy,
                            """{"jsonrpc":"2.0","id":3,"method":"tools/call",""" +
                                """"params":{"name":"$BLOCKING_TOOL","arguments":{}}}""",
                        )
                    }
                withContext(Dispatchers.Default) { withTimeout(AWAIT_TIMEOUT_MS) { toolEntered.await() } }
                clock.set(10)

                val admittedOverLimit = initialize()

                clock.set(20)
                toolRelease.complete(Unit)
                val inFlightStatus =
                    withContext(Dispatchers.Default) { withTimeout(AWAIT_TIMEOUT_MS) { inFlight.await() } }
                assertEquals(HttpStatusCode.OK, inFlightStatus)
                assertEquals(HttpStatusCode.OK, ping(busy))
                assertEquals(HttpStatusCode.OK, ping(admittedOverLimit))

                clock.set(30)
                val next = initialize()

                awaitServerSessionCount(1)
                assertEquals(HttpStatusCode.OK, ping(next))
                assertEquals(HttpStatusCode.NotFound, ping(busy))
                assertEquals(HttpStatusCode.NotFound, ping(admittedOverLimit))
            }
        }

    @Test
    fun `session idle for exactly 30 minutes is kept and is closed once idle for longer`() =
        runTest {
            withSessionLimitApp(idleExpiryLimits()) {
                val session = initialize()

                clock.set(IDLE_TIMEOUT_MS)
                letCleanupRun()
                assertEquals(1, sdkServer.sessions.size)

                clock.set(IDLE_TIMEOUT_MS + 1)
                awaitServerSessionCount(0)
                assertEquals(HttpStatusCode.NotFound, ping(session))
            }
        }

    @Test
    fun `recently used session survives idle expiry of the others`() =
        runTest {
            withSessionLimitApp(idleExpiryLimits()) {
                val idle = initialize()
                val used = initialize()
                clock.set(IDLE_TIMEOUT_MS / 2)
                assertEquals(HttpStatusCode.OK, ping(used))

                clock.set(IDLE_TIMEOUT_MS + 1)

                awaitServerSessionCount(1)
                assertEquals(HttpStatusCode.NotFound, ping(idle))
                assertEquals(HttpStatusCode.OK, ping(used))
            }
        }

    @Test
    fun `session with a request in flight is not expired`() =
        runTest {
            withSessionLimitApp(idleExpiryLimits()) {
                val busy = initialize()
                val inFlight =
                    async(Dispatchers.Default) {
                        postRequest(
                            busy,
                            """{"jsonrpc":"2.0","id":3,"method":"tools/call",""" +
                                """"params":{"name":"$BLOCKING_TOOL","arguments":{}}}""",
                        )
                    }
                withContext(Dispatchers.Default) { withTimeout(AWAIT_TIMEOUT_MS) { toolEntered.await() } }

                clock.set(IDLE_TIMEOUT_MS * 2)
                letCleanupRun()
                assertEquals(1, sdkServer.sessions.size)

                toolRelease.complete(Unit)
                val inFlightStatus =
                    withContext(Dispatchers.Default) { withTimeout(AWAIT_TIMEOUT_MS) { inFlight.await() } }
                assertEquals(HttpStatusCode.OK, inFlightStatus)
                assertEquals(HttpStatusCode.OK, ping(busy))
            }
        }

    companion object {
        private const val BLOCKING_TOOL = "blocking_tool"
        private const val CANCELLING_TOOL = "cancelling_tool"
        private const val CONCURRENT_INITIALIZES = 20
        private const val REJECTED_REQUESTS = 5
        private const val AWAIT_TIMEOUT_MS = 5_000L
        private const val POLL_INTERVAL_MS = 10L
        private const val CLEANUP_INTERVAL_MS = 20L
        private const val CLEANUP_PASSES = 10
        private const val IDLE_TIMEOUT_MS = 30L * 60 * 1000
    }
}

package com.danielealbano.androidremotecontrolmcp.mcp

import android.os.SystemClock
import android.util.Log
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationCall
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.response.header
import io.ktor.server.response.respondText
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import io.modelcontextprotocol.kotlin.sdk.server.Server
import io.modelcontextprotocol.kotlin.sdk.server.StreamableHttpServerTransport
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

private const val TAG = "MCP:StreamableHttp"
private const val MAX_SESSIONS = 100
private const val SESSION_CLEANUP_INTERVAL_MS = 60_000L
private const val SESSION_IDLE_TIMEOUT_MS = 30L * 60 * 1000 // 30 minutes

/**
 * Session limits of [mcpStreamableHttp].
 *
 * @property maxSessions The most initialized sessions kept at once. When a new session initializes and the
 *   limit is reached, the least recently active session with no request in flight is closed to make room for it.
 * @property clock The source of session activity times, in milliseconds. Defaults to the time since boot, which
 *   wall-clock changes do not move.
 * @property cleanupIntervalMs How often idle sessions are looked for and closed.
 */
class McpSessionLimits(
    val maxSessions: Int = MAX_SESSIONS,
    val clock: () -> Long = SystemClock::elapsedRealtime,
    val cleanupIntervalMs: Long = SESSION_CLEANUP_INTERVAL_MS,
) {
    init {
        require(maxSessions > 0) { "maxSessions must be positive, got: $maxSessions" }
        require(cleanupIntervalMs > 0) { "cleanupIntervalMs must be positive, got: $cleanupIntervalMs" }
    }
}

/**
 * The initialized sessions of [mcpStreamableHttp], with the time of their last request and their requests in
 * flight.
 *
 * The session count is the size of this table, so a request that never initializes a session takes no slot.
 * Admission is serialized, so concurrent initializations never evict more sessions than needed. A session with a
 * request in flight (its own `initialize` included) is never evicted or expired: claiming a request slot and
 * retiring a session are a single atomic step on the session, so eviction and idle expiry never close a session
 * under a running request, and a request that comes after gets "Session not found". An explicit DELETE closes the
 * session even with requests in flight. When every session has a request in flight, a new session is admitted
 * over the limit, and later admissions evict idle sessions until the table is back to the limit. Removing a session
 * that is already gone does nothing, so an explicit DELETE, idle expiry and eviction can race on the same session
 * safely.
 */
private class McpSessionTable(
    private val limits: McpSessionLimits,
) {
    private class Entry(
        val transport: StreamableHttpServerTransport,
        @Volatile var lastActivityMs: Long,
        requestsInFlight: Int,
    ) {
        /** The requests in flight, or a negative value once the session is retired. */
        private val requests = AtomicInteger(requestsInFlight)

        val isIdle: Boolean get() = requests.get() == 0

        fun tryAcquire(): Boolean {
            while (true) {
                val current = requests.get()
                if (current < 0) return false
                if (requests.compareAndSet(current, current + 1)) return true
            }
        }

        fun release() {
            requests.decrementAndGet()
        }

        fun tryRetire(): Boolean = requests.compareAndSet(0, RETIRED)
    }

    private val sessions = ConcurrentHashMap<String, Entry>()
    private val admissionLock = Any()

    fun get(sessionId: String): StreamableHttpServerTransport? = sessions[sessionId]?.transport

    /**
     * Starts a request on the session and records activity on it.
     *
     * @return The transport of the session, or null when the session is unknown or retired. When not null, the
     *   caller MUST call [release] when the request ends.
     */
    fun acquire(sessionId: String): StreamableHttpServerTransport? {
        val entry = sessions[sessionId]?.takeIf { it.tryAcquire() } ?: return null
        entry.lastActivityMs = limits.clock()
        return entry.transport
    }

    /** Ends a request started by [acquire] or by the `initialize` that [admit] registered, and records activity. */
    fun release(sessionId: String) {
        sessions[sessionId]?.let {
            it.lastActivityMs = limits.clock()
            it.release()
        }
    }

    /**
     * Adds a session with its `initialize` request in flight. While the table is full, first removes the least
     * recently active session with no request in flight.
     *
     * @return The removed sessions. The caller MUST close their transports.
     */
    fun admit(
        sessionId: String,
        transport: StreamableHttpServerTransport,
    ): Map<String, StreamableHttpServerTransport> =
        synchronized(admissionLock) {
            val evicted = mutableMapOf<String, StreamableHttpServerTransport>()
            while (sessions.size >= limits.maxSessions) {
                val leastRecent =
                    sessions.entries
                        .filter { it.value.isIdle }
                        .minByOrNull { it.value.lastActivityMs } ?: break
                if (leastRecent.value.tryRetire() && sessions.remove(leastRecent.key, leastRecent.value)) {
                    evicted[leastRecent.key] = leastRecent.value.transport
                }
            }
            sessions[sessionId] = Entry(transport, limits.clock(), requestsInFlight = 1)
            evicted
        }

    fun remove(sessionId: String): StreamableHttpServerTransport? = sessions.remove(sessionId)?.transport

    /**
     * Removes the sessions with no request in flight and no request for longer than [idleTimeoutMs].
     *
     * @return The removed sessions. The caller MUST close their transports.
     */
    fun removeIdle(idleTimeoutMs: Long): Map<String, StreamableHttpServerTransport> {
        val now = limits.clock()
        return sessions.entries
            .filter { (sessionId, entry) ->
                now - entry.lastActivityMs > idleTimeoutMs && entry.tryRetire() && sessions.remove(sessionId, entry)
            }.associate { (sessionId, entry) -> sessionId to entry.transport }
    }

    private companion object {
        const val RETIRED = -1
    }
}

/**
 * Local implementation of the Streamable HTTP Ktor extension (JSON-only mode).
 *
 * The MCP Kotlin SDK v0.8.3 ships [StreamableHttpServerTransport] but does not
 * yet include a Ktor convenience extension for it (only available on the SDK
 * `main` branch). This function bridges the gap.
 *
 * Uses `enableJsonResponse = true` so all responses are standard HTTP JSON —
 * no SSE is used. This ensures compatibility with cloudflared tunnels and
 * standard HTTP reverse proxies.
 *
 * Sets up three endpoints at `/mcp`:
 * - **POST** — creates a new session (first request) or dispatches to an existing one; returns JSON
 * - **GET** — returns 405 Method Not Allowed (SSE not supported in JSON-only mode)
 * - **DELETE** — terminates a session
 *
 * **Prerequisite:** Caller MUST install `ContentNegotiation` with `json(McpJson)` before calling
 * this function. The `StreamableHttpServerTransport` uses `call.respond(JSONRPCResponse/Error)`
 * internally, which requires ContentNegotiation for serialization.
 *
 * @param sessionLimits The session limits; see [McpSessionLimits].
 * @param block Provider that returns the [Server] instance for a session.
 *   May return the same instance across sessions.
 */
@Suppress("LongMethod", "CyclomaticComplexMethod")
fun Application.mcpStreamableHttp(
    publicUrlOverride: String = "",
    sessionLimits: McpSessionLimits = McpSessionLimits(),
    block: () -> Server,
) {
    val sessionTable = McpSessionTable(sessionLimits)
    val cleanupScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    // Cancel cleanup scope when the Ktor application stops
    monitor.subscribe(ApplicationStopped) {
        cleanupScope.cancel()
    }

    // Background coroutine to clean up idle sessions
    cleanupScope.launch {
        while (true) {
            delay(sessionLimits.cleanupIntervalMs)
            for ((sessionId, transport) in sessionTable.removeIdle(SESSION_IDLE_TIMEOUT_MS)) {
                Log.i(TAG, "Closing idle session: $sessionId")
                closeTransport(sessionId, transport)
            }
        }
    }

    routing {
        route("/mcp") {
            // POST — new session or message to existing session (JSON responses)
            post {
                val sessionId = call.request.headers[MCP_SESSION_ID_HEADER]
                val transport: StreamableHttpServerTransport

                if (!sessionId.isNullOrEmpty()) {
                    // Existing session — start a request on it (updates the activity timestamp)
                    transport = sessionTable.acquire(sessionId) ?: run {
                        call.respondText(
                            """{"error":"Session not found"}""",
                            ContentType.Application.Json,
                            HttpStatusCode.NotFound,
                        )
                        return@post
                    }
                } else {
                    // New session — create transport + server. The session takes a slot only when it
                    // initializes; at the limit, the least recently active idle session is evicted (never refused).
                    try {
                        transport = StreamableHttpServerTransport(enableJsonResponse = true)

                        transport.setOnSessionInitialized { initializedSessionId ->
                            val evicted = sessionTable.admit(initializedSessionId, transport)
                            for ((evictedSessionId, evictedTransport) in evicted) {
                                Log.i(
                                    TAG,
                                    "Session limit reached (${sessionLimits.maxSessions}), " +
                                        "evicting least recently active session: $evictedSessionId",
                                )
                                cleanupScope.launch { closeTransport(evictedSessionId, evictedTransport) }
                            }
                            Log.d(TAG, "Session initialized: $initializedSessionId")
                        }

                        transport.setOnSessionClosed { closedSessionId ->
                            sessionTable.remove(closedSessionId)
                            Log.d(TAG, "Session closed: $closedSessionId")
                        }

                        block().createSession(transport)
                    } catch (
                        @Suppress("TooGenericExceptionCaught") e: Exception,
                    ) {
                        Log.e(TAG, "Failed to create session", e)
                        call.respondText(
                            """{"error":"Internal server error"}""",
                            ContentType.Application.Json,
                            HttpStatusCode.InternalServerError,
                        )
                        return@post
                    }
                }

                // session=null because we're in JSON-only mode (no ServerSSESession).
                // Wrap dispatch so the per-request base URL propagates (inline) into tool handlers.
                try {
                    withContext(RequestBaseUrlElement(effectiveBaseUrl(call, publicUrlOverride))) {
                        transport.handlePostRequest(null, call)
                    }
                } finally {
                    // Ends the request started by acquire(), or the initialize registered by admit(). A new
                    // transport that did not initialize a session is closed, so its SDK session does not linger.
                    val requestSessionId = sessionId?.takeIf { it.isNotEmpty() } ?: transport.sessionId
                    if (requestSessionId != null) {
                        sessionTable.release(requestSessionId)
                    } else {
                        withContext(NonCancellable) { closeTransport(null, transport) }
                    }
                }
            }

            // GET — not supported in JSON-only mode (no SSE)
            get {
                call.response.header(HttpHeaders.Allow, "POST, DELETE")
                call.respondText(
                    """{"error":"Method Not Allowed: SSE not supported, use POST"}""",
                    ContentType.Application.Json,
                    HttpStatusCode.MethodNotAllowed,
                )
            }

            // DELETE — terminate session
            delete {
                val transport = lookupTransport(call, sessionTable::get) ?: return@delete
                transport.handleDeleteRequest(call)
            }
        }
    }
}

/**
 * Closes [transport], logging a failure instead of throwing it, so that the cleanup loop keeps running and a
 * background close cannot crash the app.
 */
private suspend fun closeTransport(
    sessionId: String?,
    transport: StreamableHttpServerTransport,
) {
    runCatching { transport.close() }.onFailure { error ->
        if (error is CancellationException) throw error
        Log.e(TAG, "Failed to close session transport: $sessionId", error)
    }
}

private suspend fun lookupTransport(
    call: ApplicationCall,
    findTransport: (String) -> StreamableHttpServerTransport?,
): StreamableHttpServerTransport? {
    val sessionId = call.request.headers[MCP_SESSION_ID_HEADER]
    if (sessionId.isNullOrEmpty()) {
        call.respondText(
            """{"error":"Bad Request: No valid session ID provided"}""",
            ContentType.Application.Json,
            HttpStatusCode.BadRequest,
        )
        return null
    }
    return findTransport(sessionId) ?: run {
        call.respondText(
            """{"error":"Session not found"}""",
            ContentType.Application.Json,
            HttpStatusCode.NotFound,
        )
        null
    }
}

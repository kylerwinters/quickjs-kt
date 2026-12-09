package com.dokar.quickjs.test

import com.dokar.quickjs.QuickJs
import com.dokar.quickjs.QuickJsInterruptedException
import com.dokar.quickjs.binding.asyncFunction
import com.dokar.quickjs.binding.function
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.newSingleThreadContext
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** An async function of one runtime that evaluates on another runtime of the same thread. */
@OptIn(DelicateCoroutinesApi::class, ExperimentalCoroutinesApi::class)
class EvaluationNestedInAnotherRuntimeTest {
    @Test
    fun cancellingTheCallerCancelsTheAsyncFunctionsOfTheOtherRuntime() = onOneThread { thread, outer, inner ->
        val started = CompletableDeferred<Unit>()
        val cancelled = CompletableDeferred<Unit>()
        inner.asyncFunction("wait") {
            started.complete(Unit)
            try {
                awaitCancellation()
            } finally {
                cancelled.complete(Unit)
            }
        }
        outer.asyncFunction("nested") { inner.evaluate<Any?>("await wait()") }

        val request = CoroutineScope(thread).launch { runCatching { outer.evaluate<Any?>("await nested()") } }
        withTimeout(WAIT) { started.await() }
        request.cancel()

        assertNotNull(withTimeoutOrNull(WAIT) { cancelled.await() }, "wait() was not cancelled with the caller")
    }

    @Test
    fun cancellingTheCallerInterruptsABusyScriptOfTheOtherRuntime() = onOneThread { thread, outer, inner ->
        val running = CompletableDeferred<Unit>()
        inner.function("running") { running.complete(Unit) }
        outer.asyncFunction("nested") { inner.evaluate<Any?>("running(); $BUSY_SCRIPT") }

        val request = CoroutineScope(thread).launch { runCatching { outer.evaluate<Any?>("await nested()") } }
        withTimeout(WAIT) { running.await() }
        val cancelledAt = TimeSource.Monotonic.markNow()
        request.cancel()
        withTimeout(WAIT) { request.join() }

        val took = cancelledAt.elapsedNow()
        assertTrue(took < BUSY / 2, "The busy script ran on for $took after its caller was cancelled")
    }

    @Test
    fun timeLimitOfTheOtherRuntimeApplies() = onOneThread { thread, outer, inner ->
        inner.evaluationTimeoutMillis = 200
        outer.asyncFunction("nested") {
            runCatching { inner.evaluate<Any?>(BUSY_SCRIPT) }.exceptionOrNull() is QuickJsInterruptedException
        }

        val stopped = withTimeout(WAIT) { withContext(thread) { outer.evaluate<Boolean>("await nested()") } }

        assertTrue(stopped, "The busy script was not stopped by the time limit of its runtime")
    }

    @Test
    fun unhandledRejectionFailsTheEvaluationThatLeftIt() = onOneThread { thread, outer, inner ->
        outer.asyncFunction("nested") {
            runCatching { inner.evaluate<Any?>("Promise.reject(new Error('Rejected')); 5") }.isFailure
        }

        val failed = withTimeout(WAIT) { withContext(thread) { outer.evaluate<Boolean>("await nested()") } }

        assertTrue(failed, "The evaluation on the other runtime did not fail")
    }

    @Test
    fun evaluationCanGoBackAndForthBetweenTheRuntimes() = onOneThread { thread, outer, inner ->
        // The second evaluation on each runtime finds the first one under way there, which waits
        // for it: it must run as a part of that one
        outer.asyncFunction("nested") { inner.evaluate<Int>("await back()") }
        inner.asyncFunction("back") { outer.evaluate<Int>("await again()") }
        outer.asyncFunction("again") { inner.evaluate<Int>("20 + 1") }

        assertEquals(21, withTimeout(WAIT) { withContext(thread) { outer.evaluate<Int>("await nested()") } })
    }

    @Test
    fun evaluationsThatEachEvaluateOnTheOtherRuntimeBothEnd() = onOneThread { thread, outer, inner ->
        // Each has its runtime when its async function asks for the other one
        val outerUnderWay = CompletableDeferred<Unit>()
        val innerUnderWay = CompletableDeferred<Unit>()
        outer.asyncFunction("toInner") {
            outerUnderWay.complete(Unit)
            innerUnderWay.await()
            inner.evaluate<Int>("1 + 1")
        }
        inner.asyncFunction("toOuter") {
            innerUnderWay.complete(Unit)
            outerUnderWay.await()
            outer.evaluate<Int>("2 + 2")
        }

        val onOuter = CoroutineScope(thread).async { outer.evaluate<Int>("await toInner()") }
        val onInner = CoroutineScope(thread).async { inner.evaluate<Int>("await toOuter()") }

        assertEquals(2, withTimeout(WAIT) { onOuter.await() })
        assertEquals(4, withTimeout(WAIT) { onInner.await() })
    }

    @Test
    fun evaluationBesideOneThatWentBackAndForthIsNotEndedWithIt() = onOneThread { thread, outer, inner ->
        // first() evaluates on the inner runtime, and that evaluation goes back to the outer one.
        // Meanwhile second() evaluates on the inner runtime too, as a part of the one of first():
        // it must run to its end, whenever the one of first() ends
        val backUnderWay = CompletableDeferred<Unit>()
        val secondUnderWay = CompletableDeferred<Unit>()
        outer.asyncFunction("first") { inner.evaluate<Int>("await back()") }
        inner.asyncFunction("back") { outer.evaluate<Int>("await hold()") }
        outer.asyncFunction("hold") {
            backUnderWay.complete(Unit)
            secondUnderWay.await()
            1
        }
        outer.asyncFunction("second") {
            backUnderWay.await()
            inner.evaluate<String>("await mark(); await slow(); 'done'")
        }
        inner.asyncFunction("mark") { secondUnderWay.complete(Unit) }
        inner.asyncFunction("slow") { delay(300) }

        val result = withTimeout(WAIT) {
            withContext(thread) {
                outer.evaluate<String>("const all = await Promise.all([first(), second()]); all[1]")
            }
        }

        assertEquals("done", result)
    }

    /** Runs [block] with two runtimes on one thread. The test waits on other threads, in real time. */
    private fun onOneThread(
        block: suspend (thread: CoroutineDispatcher, outer: QuickJs, inner: QuickJs) -> Unit,
    ) = runTest {
        withContext(Dispatchers.Default) {
            val thread = newSingleThreadContext("runtimes")
            val outer = withContext(thread) { QuickJs.create(thread) }
            val inner = withContext(thread) { QuickJs.create(thread) }
            try {
                block(thread, outer, inner)
            } finally {
                // With a time limit: a failure may have left the thread busy or stuck
                val closing = CoroutineScope(thread).launch {
                    inner.close()
                    outer.close()
                }
                val closed = withContext(NonCancellable) { withTimeoutOrNull(WAIT) { closing.join() } }
                if (closed != null) thread.close()
            }
        }
    }

    private companion object {
        /** For a single wait, so that a hang fails the test instead of hanging the build. */
        val WAIT = 10.seconds

        /** How long the busy script keeps the thread if nothing stops it. */
        val BUSY = 6.seconds
        val BUSY_SCRIPT = "const end = Date.now() + ${BUSY.inWholeMilliseconds}; while (Date.now() < end) {}"
    }
}

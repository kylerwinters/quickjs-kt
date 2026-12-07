package com.dokar.quickjs

import com.dokar.quickjs.binding.AsyncFunctionBinding
import com.dokar.quickjs.binding.Binding
import com.dokar.quickjs.binding.FunctionBinding
import com.dokar.quickjs.binding.JsObjectHandle
import com.dokar.quickjs.binding.ObjectBinding
import com.dokar.quickjs.bridge.AsyncCall
import com.dokar.quickjs.bridge.ExecuteJobResult
import com.dokar.quickjs.bridge.JsPromise
import com.dokar.quickjs.bridge.compile
import com.dokar.quickjs.bridge.countingHostCall
import com.dokar.quickjs.bridge.defineFunction
import com.dokar.quickjs.bridge.defineObject
import com.dokar.quickjs.bridge.evaluate
import com.dokar.quickjs.bridge.executePendingJob
import com.dokar.quickjs.bridge.freeHostCallCounter
import com.dokar.quickjs.bridge.invokeJsFunction
import com.dokar.quickjs.bridge.ktMemoryUsage
import com.dokar.quickjs.bridge.newHostCallCounter
import com.dokar.quickjs.bridge.objectHandleToStableRef
import com.dokar.quickjs.bridge.resolveModuleGraph
import com.dokar.quickjs.bridge.installModuleLoader
import com.dokar.quickjs.bridge.installPromiseRejectionHandler
import com.dokar.quickjs.bridge.updateStackTop
import com.dokar.quickjs.converter.TypeConverter
import com.dokar.quickjs.converter.TypeConverters
import com.dokar.quickjs.converter.castValueOr
import com.dokar.quickjs.converter.typeOfInstance
import com.dokar.quickjs.internal.isInBindingCallback
import com.dokar.quickjs.internal.withBindingCallback
import com.dokar.quickjs.util.withLockSync
import kotlinx.cinterop.COpaquePointer
import kotlinx.cinterop.CPointer
import kotlinx.cinterop.CValue
import kotlinx.cinterop.ExperimentalForeignApi
import kotlinx.cinterop.StableRef
import kotlinx.cinterop.toLong
import kotlinx.cinterop.toKStringFromUtf8
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import quickjs.JSContext
import quickjs.JSRuntime
import quickjs.JS_FreeContext
import quickjs.JS_FreeRuntime
import quickjs.JS_GetRuntime
import quickjs.JS_NewContext
import quickjs.JS_NewRuntime
import quickjs.JS_RunGC
import quickjs.JS_SetMaxStackSize
import quickjs.JS_SetMemoryLimit
import quickjs.JsException
import quickjs.QJSValue
import quickjs.qjs_free_value
import quickjs.qjs_get_exception
import quickjs.qjs_interrupt_check_or_throw
import quickjs.qjs_interrupt_clear_pending_jobs
import quickjs.qjs_interrupt_fired
import quickjs.qjs_interrupt_free
import quickjs.qjs_interrupt_install
import quickjs.qjs_interrupt_poll
import quickjs.qjs_interrupt_request
import quickjs.qjs_interrupt_reset
import quickjs.qjs_module_install_attribute_checker
import quickjs.qjs_module_loader_free
import quickjs.qjs_module_loader_resume
import quickjs.qjs_promise_rejection_tracker_free
import quickjs.qjs_promise_rejection_tracker_resume
import quickjs.qjs_promise_rejection_tracker_suspend
import quickjs.quickjs_version
import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.coroutines.cancellation.CancellationException
import kotlin.coroutines.coroutineContext
import kotlin.reflect.typeOf

/**
 * Kotlin/Native implementation of [QuickJs] backed by C interop pointers ([JSRuntime], [JSContext]).
 *
 * Concurrency & Architecture:
 * - **Threads**: QuickJS is single-threaded; any thread holding [jsMutex] updates the native stack top
 *   before JS execution. Async bindings execute concurrently on [jobDispatcher].
 * - **Mutexes**:
 *   - [rootEvaluationMutex]: Serializes top-level evaluations while allowing nested calls in the same session.
 *   - [jsMutex]: Guards all native runtime/context access across threads (eval, microtasks, bindings, GC, close).
 *   - [jobsMutex]: Protects session state, active promises, and tracked [asyncJobs]. It is only ever
 *     taken with `withLockSync`, never with the suspending `withLock`, and never held while a job is cancelled:
 *     see the property.
 *   - [interruptMutex]: Synchronizes native interrupt requests and polling independently of [jsMutex].
 * - **Sessions**: [EvaluationSession] scopes an evaluation tree (root eval + child evals triggered by async bindings),
 *   tracking active evaluations, unhandled promise rejections, and background coroutine cancellation.
 *
 * Execution Flow (Vertical):
 * ```
 * ┌──────────────────────────────────────────────┐
 * │ evaluate(code / bytecode)                    │
 * └──────────────────────┬───────────────────────┘
 *                        │
 *                        ▼
 * ┌──────────────────────────────────────────────┐
 * │ evalAndAwait                                 │
 * │ • Lock rootEvaluationMutex (if root)         │
 * │ • Setup interrupt deadline & cancel hook     │
 * └──────────────────────┬───────────────────────┘
 *                        │
 *                        ▼
 * ┌──────────────────────────────────────────────┐
 * │ evalInSession                                │
 * │ • Load queued ES modules                     │
 * │ • Evaluate via JS_EVAL_FLAG_ASYNC -> Promise │
 * └──────────────────────┬───────────────────────┘
 *                        │
 *                        ▼
 * ┌──────────────────────────────────────────────┐
 * │ awaitEvaluateResult                          │◄───┐
 * │ • Drain microtasks (executePendingJob)       │    │
 * │ • Check interrupt & unhandled rejections     │    │ progress
 * └──────────────────────┬───────────────────────┘    │ signal
 *                        │                            │
 *                        ▼                            │
 *               [Result completed & ]──── No ─────────┘
 *               [no active asyncJobs] (suspend on runtimeProgress)
 *                        │
 *                       Yes
 *                        ▼
 * ┌──────────────────────────────────────────────┐
 * │ checkException                               │
 * │ • Extract resolved result or throw failure   │
 * └──────────────────────┬───────────────────────┘
 *                        │
 *                        ▼
 * ┌──────────────────────────────────────────────┐
 * │ finally                                      │
 * │ • Free result promise                        │
 * │ • Cancel active jobs & clear pending queue   │
 * │ • Release async calls that are still pending │
 * └──────────────────────────────────────────────┘
 * ```
 */
@OptIn(ExperimentalForeignApi::class, ExperimentalAtomicApi::class)
actual class QuickJs private constructor(
    private val jobDispatcher: CoroutineDispatcher,
    private val moduleLoader: ModuleLoader?,
) {
    private val moduleNormalizer = moduleLoader?.normalizer

    private val runtime: CPointer<JSRuntime> = JS_NewRuntime()?.also { newHostCallCounter(it) }
        ?: qjsError("Failed to create js runtime.")

    private val context: CPointer<JSContext> = JS_NewContext(runtime) ?: run {
        freeHostCallCounter(runtime)
        JS_FreeRuntime(runtime)
        qjsError("Failed to create js context.")
    }

    private val ref = StableRef.create(this)

    private var interruptState: COpaquePointer? = null
    private var promiseRejectionTrackerState: COpaquePointer? = null
    private var moduleLoaderState: COpaquePointer? = null

    private var evalException: Throwable? = null
    /**
     * The key of this instance's [EvaluationSession] in a coroutine context. Every instance has a
     * key of its own. With one key for all instances, an evaluation started on this instance from
     * inside an async function of another instance took that instance's session for its own and
     * ran as a nested evaluation of it: cancelling its caller and the time limit did not interrupt
     * it, its async functions were not cancelled with it, and its unhandled rejections failed the
     * other instance's evaluation.
     */
    private val sessionKey = object : CoroutineContext.Key<EvaluationSession> {}

    private var currentEvaluationSession: EvaluationSession? = null

    private val exceptionHandler = CoroutineExceptionHandler { _, throwable ->
        if (evalException == null) {
            evalException = throwable
        }
    }
    private val coroutineScope = CoroutineScope(jobDispatcher + exceptionHandler)

    private val objectBindings = mutableMapOf<Long, ObjectBinding>()
    private val globalFunctions = mutableMapOf<String, Binding>()
    private val nativeCloseHandlers = mutableListOf<(QuickJsNativeContext) -> Unit>()

    private val managedJsValues = mutableListOf<CValue<QJSValue>>()

    /**
     * Calls of async functions that are not settled yet. A call is released when it is settled,
     * or when its evaluation ends. Guarded by [jsMutex].
     */
    private val asyncCalls = mutableSetOf<AsyncCall>()

    private val modules = mutableListOf<ByteArray>()
    private var resolvingModuleNames: LinkedHashSet<String>? = null
    /** Suppresses parent notifications after a nested synchronous loader failure. */
    internal var moduleLoadFailureVersion = 0L
        private set

    /**
     * Only ever taken with `withLockSync`. A coroutine that waits for a [Mutex] with the suspending
     * `withLock` is handed the lock when its holder lets go, before it runs again. If it needs the
     * engine's thread to run again, and that thread is meanwhile trying the same lock with
     * `withLockSync` (the completion handler of a host call does), neither ever gets on: close()
     * called from another thread used to end like that.
     */
    private val jobsMutex = Mutex()
    private val asyncJobs = mutableListOf<AsyncJob>()
    private val activePromises = mutableListOf<JsPromise>()

    /**
     * Avoid concurrent executions.
     */
    private val jsMutex = Mutex()
    private val interruptMutex = Mutex()
    private val rootEvaluationMutex = Mutex()
    private val runtimeProgress = MutableStateFlow(0L)

    @PublishedApi
    internal actual val typeConverters = TypeConverters()

    private val closed = AtomicBoolean(false)

    actual var isClosed: Boolean
        get() = closed.load()
        private set(value) = closed.store(value)

    actual val version: String
        get() {
            ensureNotClosed()
            return quickjs_version()!!.toKStringFromUtf8()
        }

    actual var memoryLimit: Long = -1
        set(value) {
            withJsLockSync {
                ensureNotClosed()
                field = value
                updateStackTop(runtime)
                JS_SetMemoryLimit(runtime, value.toULong())
            }
        }

    actual var maxStackSize: Long = 256 * 1024L
        set(value) {
            withJsLockSync {
                ensureNotClosed()
                field = value
                updateStackTop(runtime)
                JS_SetMaxStackSize(runtime, value.toULong())
            }
        }

    actual val memoryUsage: MemoryUsage
        get() = withJsLockSync {
            ensureNotClosed()
            updateStackTop(runtime)
            runtime.ktMemoryUsage()
        }

    actual var evaluationTimeoutMillis: Long = -1L

    actual fun interruptEvaluation() {
        interruptMutex.withLockSync {
            ensureNotClosed()
            qjs_interrupt_request(interruptState)
        }
        signalRuntimeProgress()
    }

    @ExperimentalQuickJsApi
    actual fun <T> withNativeContext(block: (QuickJsNativeContext) -> T): T {
        return withJsLockSync {
            ensureNotClosed()
            updateStackTop(runtime)
            block(
                QuickJsNativeContext(
                    contextAddress = context.toLong(),
                    runtimeAddress = runtime.toLong(),
                )
            )
        }
    }

    @ExperimentalQuickJsApi
    actual fun onNativeClose(cleanup: (QuickJsNativeContext) -> Unit) {
        withJsLockSync {
            ensureNotClosed()
            nativeCloseHandlers += cleanup
        }
    }

    init {
        // Give the runtime the default that maxStackSize states. Until the property is assigned
        // the engine would otherwise keep its own limit of 1 MB, larger than the stack of a
        // secondary thread on iOS: deep recursion then overflows the real stack and ends the
        // process instead of raising an error.
        updateStackTop(runtime)
        JS_SetMaxStackSize(runtime, maxStackSize.toULong())
        interruptState = qjs_interrupt_install(runtime)
        val trackerState = installPromiseRejectionHandler(ref, runtime)
        if (trackerState == null) {
            JS_FreeContext(context)
            interruptState?.let { qjs_interrupt_free(runtime, it) }
            interruptState = null
            freeHostCallCounter(runtime)
            JS_FreeRuntime(runtime)
            ref.dispose()
            qjsError("Failed to install promise rejection tracker.")
        }
        promiseRejectionTrackerState = trackerState
        if (moduleLoader != null) {
            val loaderState = installModuleLoader(ref, runtime, interruptState)
            if (loaderState == null) {
                JS_FreeContext(context)
                qjs_promise_rejection_tracker_free(runtime, trackerState)
                promiseRejectionTrackerState = null
                interruptState?.let { qjs_interrupt_free(runtime, it) }
                interruptState = null
                freeHostCallCounter(runtime)
                JS_FreeRuntime(runtime)
                ref.dispose()
                qjsError("Failed to install module loader.")
            }
            moduleLoaderState = loaderState
        } else {
            qjs_module_install_attribute_checker(runtime)
        }
    }

    actual fun addTypeConverters(vararg converters: TypeConverter<*, *>) {
        typeConverters.addConverters(*converters)
    }

    actual fun defineBinding(
        name: String,
        binding: ObjectBinding,
        parent: JsObjectHandle
    ): JsObjectHandle {
        return withJsLockSync {
            ensureNotClosed()
            val handle = context.defineObject(
                quickJsRef = ref,
                parentHandle = parent.nativeHandle,
                name = name,
                binding = binding,
            )
            objectBindings[handle] = binding
            JsObjectHandle(handle)
        }
    }

    actual fun <R> defineBinding(
        name: String,
        binding: FunctionBinding<R>
    ) {
        withJsLockSync {
            ensureNotClosed()
            context.defineFunction(
                quickJsRef = ref,
                parent = null,
                parentHandle = JsObjectHandle.globalThis.nativeHandle,
                name = name,
                isAsync = false,
            )
            globalFunctions[name] = binding
        }
    }

    actual fun <R> defineBinding(
        name: String,
        binding: AsyncFunctionBinding<R>
    ) {
        withJsLockSync {
            ensureNotClosed()
            context.defineFunction(
                quickJsRef = ref,
                parent = null,
                parentHandle = JsObjectHandle.globalThis.nativeHandle,
                name = name,
                isAsync = true,
            )
            globalFunctions[name] = binding
        }
    }

    @Throws(QuickJsException::class)
    actual fun addModule(name: String, code: String) {
        withJsLockSync {
            ensureNotClosed()
            modules.add(context.compile(code = code, filename = name, asModule = true))
        }
    }

    actual fun addModule(bytecode: ByteArray) {
        withJsLockSync {
            ensureNotClosed()
            modules.add(bytecode)
        }
    }

    @Throws(QuickJsException::class)
    actual fun compile(
        code: String,
        filename: String,
        asModule: Boolean
    ): ByteArray {
        return withJsLockSync {
            ensureNotClosed()
            return context.compile(code = code, filename = filename, asModule = asModule)
        }
    }

    @Throws(QuickJsException::class)
    actual fun resolveModuleGraph(entryBytecode: ByteArray): Set<String> = withJsLockSync {
        ensureNotClosed()
        val graphContext = JS_NewContext(runtime)
            ?: qjsError("Failed to create module graph context.")
        val names = linkedSetOf<String>()
        resolvingModuleNames = names
        try {
            names += graphContext.resolveModuleGraph(entryBytecode)
            names
        } finally {
            resolvingModuleNames = null
            JS_FreeContext(graphContext)
        }
    }

    @Throws(QuickJsException::class, CancellationException::class)
    actual suspend inline fun <reified T> evaluate(bytecode: ByteArray): T {
        return castValueOr(evalInternal(bytecode = bytecode), typeOf<T>()) {
            typeConverters.convert(
                source = it,
                sourceType = typeOfInstance(typeConverters, it),
                targetType = typeOf<T>()
            )
        }
    }

    @Throws(QuickJsException::class, CancellationException::class)
    actual suspend inline fun <reified T> evaluate(
        code: String,
        filename: String,
        asModule: Boolean
    ): T {
        return castValueOr(
            evalInternal(code = code, filename = filename, asModule = asModule),
            typeOf<T>()
        ) {
            typeConverters.convert(
                source = it,
                sourceType = if (it is JsPromise) typeOf<JsPromise>() else typeOfInstance(typeConverters, it),
                targetType = typeOf<T>()
            )
        }
    }

    @PublishedApi
    @Throws(QuickJsException::class, CancellationException::class)
    internal suspend fun evalInternal(bytecode: ByteArray): Any? = evalAndAwait {
        context.evaluate(bytecode = bytecode)
    }

    @PublishedApi
    @Throws(QuickJsException::class, CancellationException::class)
    internal suspend fun evalInternal(
        code: String,
        filename: String,
        asModule: Boolean
    ): Any? = evalAndAwait {
        context.evaluate(code = code, filename = filename, asModule = asModule)
    }

    actual fun gc() {
        withJsLockSync {
            ensureNotClosed()
            updateStackTop(runtime)
            JS_RunGC(runtime)
        }
    }

    actual fun close() {
        if (isInBindingCallback(this)) {
            qjsError("Cannot close QuickJs from within a binding callback.")
        }
        if (!closed.compareAndSet(expectedValue = false, newValue = true)) return
        // A busy evaluation holds the JS lock until it returns, so interrupt it
        // first. Without this, closing while something like 'while(true){}' is
        // running would wait forever.
        requestInterruptIfOpen()
        val (jobsToCancel, promisesToFree) = jobsMutex.withLockSync {
            evalException = null
            val jobs = asyncJobs.map { it.job }
            asyncJobs.clear()
            val promises = activePromises.toList()
            activePromises.clear()
            jobs to promises
        }
        // Not under the lock: a job that ends at once runs its completion handler here, and that
        // handler takes the lock
        jobsToCancel.forEach { it.cancel() }
        signalRuntimeProgress()
        var nativeCleanupError: Throwable? = null
        jsMutex.withLockSync {
            updateStackTop(runtime)
            nativeCloseHandlers.asReversed().forEach { cleanup ->
                try {
                    cleanup(
                        QuickJsNativeContext(
                            contextAddress = context.toLong(),
                            runtimeAddress = runtime.toLong(),
                        )
                    )
                } catch (error: Throwable) {
                    if (nativeCleanupError == null) nativeCleanupError = error
                }
            }
            nativeCloseHandlers.clear()
            promisesToFree.forEach { it.free(context) }
            releaseAsyncCalls()
            managedJsValues.forEach { qjs_free_value(context, it) }
            managedJsValues.clear()
            // Dispose stable refs
            objectBindings.keys.forEach { handle ->
                objectHandleToStableRef(handle)?.let {
                    qjs_free_value(context, it.get())
                    it.dispose()
                }
            }
            objectBindings.clear()
            globalFunctions.clear()
            JS_FreeContext(context)
            moduleLoaderState?.let {
                qjs_module_loader_free(runtime, it)
                moduleLoaderState = null
            }
            promiseRejectionTrackerState?.let {
                qjs_promise_rejection_tracker_free(runtime, it)
                promiseRejectionTrackerState = null
            }
            interruptMutex.withLockSync {
                interruptState?.let { qjs_interrupt_free(runtime, it) }
                interruptState = null
            }
            freeHostCallCounter(runtime)
            JS_FreeRuntime(runtime)
        }
        modules.clear()
        ref.dispose()
        nativeCleanupError?.let { throw it }
    }

    /** Bridges a JS async binding call to a Kotlin coroutine, signaling progress on completion. */
    internal actual fun invokeAsyncFunction(
        args: Array<Any?>,
        block: suspend (bindingArgs: Array<Any?>) -> Any?
    ) {
        if (isClosed) return
        val session = currentEvaluationSession
            ?: qjsError("Async function was invoked outside an evaluation.")
        val call = args[0] as AsyncCall
        val job = coroutineScope.launch(
            context = session.outerSessions + session,
            start = CoroutineStart.LAZY,
        ) {
            try {
                val result = block(args.sliceArray(2..<args.size))
                jsMutex.withLock {
                    if (isClosed || !isActive || pollInterrupt()) return@withLock
                    withEvaluationSession(session) {
                        settleAsyncCall(call, result, isRejection = false)
                    }
                }
                signalRuntimeProgress()
            } catch (e: Throwable) {
                jsMutex.withLock {
                    if (isClosed || !isActive || pollInterrupt()) return@withLock
                    withEvaluationSession(session) {
                        settleAsyncCall(call, e, isRejection = true)
                    }
                }
                signalRuntimeProgress()
            }
        }
        val added = jobsMutex.withLockSync {
            if (isClosed) {
                false
            } else {
                asyncJobs += AsyncJob(job, session)
                true
            }
        }
        if (!added) {
            job.cancel()
            return
        }
        job.invokeOnCompletion {
            jobsMutex.withLockSync { asyncJobs.removeAll { it.job == job } }
            signalRuntimeProgress()
        }
        job.start()
    }

    /** Coordinates evaluation, root-level locking, and interrupt/cancellation translation. */
    private suspend inline fun evalAndAwait(
        crossinline block: () -> JsPromise
    ): Any? {
        ensureNotClosed()
        val inheritedSession = coroutineContext[sessionKey]
        if (inheritedSession != null) {
            return try {
                evalInSession(inheritedSession, isRoot = false, block)
            } catch (e: QuickJsException) {
                coroutineContext.ensureActive()
                if (isClosed) throw CancellationException("Already closed.")
                if (pollInterrupt()) {
                    throw QuickJsInterruptedException(e.message)
                }
                throw e
            }
        }
        return rootEvaluationMutex.withLock {
            evalException = null
            // A request made between evaluations may have fired in other JS calls.
            if (wasInterrupted()) {
                jsMutex.withLock { if (!isClosed) clearInterruptedRuntime() }
            }
            resetInterruptState(evaluationTimeoutMillis)
            // Cancellation alone can't stop busy JavaScript, so hook it up
            // to a native interrupt.
            val session = EvaluationSession(sessionKey, coroutineContext.evaluationSessions())
            val interruptOnCancel = Job(coroutineContext.job)
            interruptOnCancel.invokeOnCompletion { cause ->
                if (cause is CancellationException) {
                    requestInterruptIfOpen()
                    // The async functions are cancelled here too, and not only at the end of the
                    // evaluation: getting there needs this runtime's thread, and one of them may be
                    // keeping it with a busy script of another runtime. Cancelling that async
                    // function from here is what interrupts the script.
                    cancelAsyncJobsOf(session)
                }
            }
            try {
                evalInSession(session, isRoot = true, block)
            } catch (e: QuickJsException) {
                // Cancellation wins over the interrupt error
                coroutineContext.ensureActive()
                // close() interrupts too, report it like the other close paths
                if (isClosed) throw CancellationException("Already closed.")
                if (pollInterrupt()) {
                    throw QuickJsInterruptedException(e.message)
                }
                throw e
            } finally {
                interruptOnCancel.complete()
                // The flags are reset with the engine in hand, and the stack limit is restored
                // first when an interrupt has fired. An interrupt sets the limit to 1 byte.
                // Reset without the engine, the flags could be cleared just after a script
                // that a host function of this evaluation was still running had been
                // interrupted. Nothing then said that the limit was to be restored, and every
                // later evaluation failed with "stack overflow".
                withContext(NonCancellable) {
                    jsMutex.withLock {
                        if (!isClosed && wasInterrupted()) clearInterruptedRuntime()
                        resetInterruptState(0L)
                        // From here on no evaluation of a host function of this one starts or
                        // goes on: it would run with the flags that were just reset
                        session.ended = true
                    }
                }
            }
        }
    }

    /** Cancels the async functions of [session] that are still running. May be called on any thread. */
    private fun cancelAsyncJobsOf(session: EvaluationSession) {
        val jobs = jobsMutex.withLockSync {
            asyncJobs.filter { it.session === session && it.job.isActive }.map { it.job }
        }
        jobs.forEach { it.cancel() }
    }

    private fun requestInterruptIfOpen() {
        interruptMutex.withLockSync {
            interruptState?.let { qjs_interrupt_request(it) }
        }
    }

    private fun resetInterruptState(timeoutMillis: Long) {
        interruptMutex.withLockSync {
            interruptState?.let { qjs_interrupt_reset(it, timeoutMillis) }
        }
    }

    private fun wasInterrupted(): Boolean = interruptMutex.withLockSync {
        interruptState?.let { qjs_interrupt_fired(it) != 0 } ?: false
    }

    internal fun pollInterrupt(): Boolean = interruptMutex.withLockSync {
        interruptState?.let { qjs_interrupt_poll(it) != 0 } ?: false
    }

    internal fun checkInterruptOrThrow(ctx: CPointer<JSContext>): Boolean =
        interruptMutex.withLockSync {
            interruptState?.let { qjs_interrupt_check_or_throw(ctx, it) != 0 } ?: false
        }

    /**
     * Post-callback interrupt check: an interrupt raised while a host callback ran replaces
     * its result (or catchable error) with the uncatchable interrupt error.
     */
    internal fun checkInterruptResult(
        ctx: CPointer<JSContext>,
        result: CValue<QJSValue>,
    ): CValue<QJSValue> {
        if (!checkInterruptOrThrow(ctx)) return result
        qjs_free_value(ctx, result)
        return JsException()
    }

    private inline fun <T> withJsLockSync(block: () -> T): T {
        if (isInBindingCallback(this)) return block()
        return jsMutex.withLockSync(block)
    }

    /** Runs evaluation within [session], awaiting the result and cleaning up in `finally`. */
    private suspend inline fun evalInSession(
        session: EvaluationSession,
        isRoot: Boolean,
        crossinline block: () -> JsPromise,
    ): Any? {
        var resultPromise: JsPromise? = null
        var evaluation: EvaluationState? = null
        try {
            loadModules(session)
            jsMutex.withLock {
                ensureNotClosed()
                ensureNotEnded(session)
                val promise = withEvaluationSession(session) { block() }
                resultPromise = promise
                val state = EvaluationState(promiseId = promise.identity)
                evaluation = state
                jobsMutex.withLockSync {
                    if (isClosed) {
                        promise.free(context)
                        resultPromise = null
                        throw QuickJsException("Already closed.")
                    }
                    state.exception = session.unhandledRejections.remove(state.promiseId)
                    session.evaluations[state.promiseId] = state
                    activePromises.add(promise)
                }
            }
            val promise = resultPromise ?: qjsError("Evaluation result was not initialized.")
            val state = evaluation ?: qjsError("Evaluation state was not initialized.")
            awaitEvaluateResult(session, promise, state, isRoot)
            checkException(session, state, isRoot)
            jsMutex.withLock {
                ensureNotClosed()
                ensureNotEnded(session)
                updateStackTop(JS_GetRuntime(context))
                return withEvaluationSession(session) { promise.result(context) }
            }
        } finally {
            val promise = resultPromise
            val clearJobs = isRoot && pollInterrupt()
            if (promise != null || isRoot) {
                withContext(NonCancellable) {
                    val jobsToCancel = jobsMutex.withLockSync {
                        if (promise != null) {
                            evaluation?.let { session.evaluations.remove(it.promiseId) }
                        }
                        if (isRoot) {
                            asyncJobs.filter { it.session === session && it.job.isActive }
                                .map { it.job }
                        } else {
                            emptyList()
                        }
                    }
                    jobsToCancel.forEach { it.cancel() }
                    jsMutex.withLock {
                        // The promise is freed by whoever takes it out of activePromises:
                        // this evaluation, or close(), which frees all it finds there. So it
                        // is taken out only here, with the engine in hand. Taken out before,
                        // a close() that came in between found nothing to free, and this
                        // evaluation then found the engine closed and freed nothing either.
                        // A promise that is never freed keeps the whole runtime allocated.
                        val mine = promise != null &&
                                jobsMutex.withLockSync { activePromises.remove(promise) }
                        if (mine) promise?.free(context)
                        if (!isClosed) {
                            qjs_free_value(context, qjs_get_exception(context))
                            // No async call outlives its evaluation: the ones that are not
                            // settled by now were abandoned with their jobs
                            if (isRoot) releaseAsyncCalls()
                            if (clearJobs) clearInterruptedRuntime()
                        }
                    }
                }
            }
        }
    }

    /**
     * Drops queued jobs and restores the stack size limited by the interrupt handler.
     * Must be called with [jsMutex] held on an open runtime.
     */
    private fun clearInterruptedRuntime() {
        qjs_promise_rejection_tracker_suspend(runtime)
        qjs_interrupt_clear_pending_jobs(runtime, maxStackSize)
        qjs_module_loader_resume(runtime, moduleLoaderState)
        qjs_promise_rejection_tracker_resume(runtime, promiseRejectionTrackerState)
    }

    /** Drives the event loop by draining pending microtasks and awaiting async jobs. */
    private suspend fun awaitEvaluateResult(
        session: EvaluationSession,
        resultPromise: JsPromise,
        evaluation: EvaluationState,
        isRoot: Boolean,
    ) {
        while (true) {
            val observedProgress = runtimeProgress.value
            val (resultPending, executedJobs) = jsMutex.withLock {
                if (isClosed) throw CancellationException("Already closed.")
                ensureNotEnded(session)
                withEvaluationSession(session) {
                    var executedAny = false
                    // Not stopped by an unhandled rejection: one can be handled by a job still queued.
                    while (!pollInterrupt() && evaluation.exception == null) {
                        val execResult = executePendingJob(runtime)
                        if (execResult is ExecuteJobResult.Failure) {
                            throw execResult.error
                        }
                        val executed = execResult == ExecuteJobResult.Success
                        executedAny = executedAny || executed
                        if (!executed || pollInterrupt()) break
                    }
                    resultPromise.isPending(context) to executedAny
                }
            }

            val interrupted = pollInterrupt()
            var hasUnhandledException = false
            val activeJobs = if (isRoot) {
                jobsMutex.withLockSync {
                    hasUnhandledException = evaluation.exception != null ||
                            session.unhandledRejections.isNotEmpty()
                    asyncJobs.filter { it.session === session && it.job.isActive }
                        .map { it.job }
                }
            } else {
                emptyList()
            }
            if (interrupted || hasUnhandledException) {
                activeJobs.forEach { it.cancel() }
                return
            }
            val hasActiveJobs = activeJobs.isNotEmpty()
            val progressUnchanged = runtimeProgress.value == observedProgress

            if (executedJobs) signalRuntimeProgress()

            if (!resultPending && !hasActiveJobs && progressUnchanged) {
                return
            }

            if (!resultPending && !hasActiveJobs) continue
            runtimeProgress.first { it != observedProgress }
        }
    }

    /** Returns whether the native bridge should install the custom module normalizer. */
    internal fun hasModuleNormalizer(): Boolean = moduleNormalizer != null

    /** Resolves an import specifier to its canonical module name for the native bridge. */
    internal fun normalizeModule(baseName: String, requestedName: String): String =
        requireNotNull(moduleNormalizer) {
            "A module normalizer is not configured."
        }.normalize(baseName, requestedName)

    /** Loads content from the runtime-scoped module loader. */
    internal fun loadModule(name: String, type: ModuleImportType): ModuleContent? {
        resolvingModuleNames?.add(name)
        return moduleLoader?.load(name, type)
    }

    /** Delivers source-compiled bytecode to the runtime-scoped module loader. */
    internal fun onModuleCompiled(name: String, bytecode: ByteArray) {
        moduleLoader?.onCompiled(name, bytecode)
    }

    /** Reports a failed module loading attempt to the runtime's loader. */
    internal fun onModuleLoadFailed(name: String, type: ModuleImportType) {
        moduleLoadFailureVersion++
        moduleLoader?.onLoadFailed(name, type)
    }

    /** Loads queued modules using the legacy addModule behavior. */
    private suspend fun loadModules(session: EvaluationSession) = jsMutex.withLock {
        ensureNotClosed()
        ensureNotEnded(session)
        withEvaluationSession(session) {
            while (modules.isNotEmpty()) {
                val module = modules.removeFirst()
                context.evaluate(module).free(context)
            }
        }
    }

    /**
     * Refuses to go on with an evaluation that a host function has made when the evaluation that
     * called the host function has ended. Must be called with [jsMutex] held.
     */
    private fun ensureNotEnded(session: EvaluationSession) {
        if (session.ended) {
            throw CancellationException("The evaluation that started this one has ended.")
        }
    }

    private fun ensureNotClosed() {
        if (isClosed) {
            qjsError("Already closed.")
        }
    }

    private fun checkException(
        session: EvaluationSession,
        evaluation: EvaluationState,
        isRoot: Boolean,
    ) {
        // An interrupt (timeout, cancellation, close) wins over pending failures,
        // which may be unrelated rejections or non-QuickJsException errors.
        if (pollInterrupt()) {
            jobsMutex.withLockSync {
                evaluation.exception = null
                if (isRoot) {
                    session.unhandledRejections.clear()
                    evalException = null
                }
            }
            throw QuickJsException("InternalError: interrupted")
        }
        val exception = jobsMutex.withLockSync {
            evaluation.exception.also { evaluation.exception = null }
                ?: if (isRoot) {
                    session.unhandledRejections.entries.firstOrNull()?.let {
                        session.unhandledRejections.remove(it.key)
                    }
                } else {
                    null
                }
                ?: evalException.also { evalException = null }
        }
        if (exception != null) throw exception
    }

    internal fun addManagedJsValues(vararg value: CValue<QJSValue>) {
        managedJsValues.addAll(value)
    }

    internal fun addAsyncCall(call: AsyncCall) {
        asyncCalls.add(call)
    }

    /** Frees [call], unless it is over already. Must be called with [jsMutex] held. */
    internal fun releaseAsyncCall(call: AsyncCall) {
        if (asyncCalls.remove(call)) call.free(context)
    }

    /** Frees the async calls that are still pending. Must be called with [jsMutex] held. */
    private fun releaseAsyncCalls() {
        val calls = asyncCalls.toList()
        asyncCalls.clear()
        calls.forEach { it.free(context) }
    }

    /**
     * Settles the promise of [call] and releases the call. Does nothing if the call is over
     * already. Must be called with [jsMutex] held.
     */
    private fun settleAsyncCall(call: AsyncCall, value: Any?, isRejection: Boolean) {
        if (call !in asyncCalls) return
        val func = if (isRejection) call.rejectFunc else call.resolveFunc
        try {
            context.invokeJsFunction(func, arrayOf(value))
        } catch (e: Throwable) {
            // A result that cannot be passed to JavaScript: the caller rejects the promise
            // with the reason
            if (!isRejection && call.promise.isPending(context)) throw e
            // The promise cannot be settled, or it is settled but QuickJS has no memory to
            // queue the job that tells the script. Report it as an unhandled rejection, so the
            // evaluation ends with the error instead of waiting for ever. The call stays until
            // then, which keeps the identity of the promise valid.
            setUnhandledPromiseRejection(call.promise.identity, e)
            return
        }
        releaseAsyncCall(call)
    }

    internal fun onCallBindingGetter(
        parentHandle: Long,
        name: String,
    ): Any? = withBindingCallback(this) {
        ensureNotClosed()
        if (pollInterrupt()) throw QuickJsInterruptedException("Evaluation was interrupted.")
        val binding = objectBindings[parentHandle] ?: qjsError("Parent not found.")
        countingHostCall(runtime) { binding.getter(name) }
    }

    internal fun onCallBindingSetter(
        parentHandle: Long,
        name: String,
        value: Any?
    ) = withBindingCallback(this) {
        ensureNotClosed()
        if (pollInterrupt()) throw QuickJsInterruptedException("Evaluation was interrupted.")
        val binding = objectBindings[parentHandle] ?: qjsError("Parent not found.")
        countingHostCall(runtime) { binding.setter(name, value) }
    }

    internal fun onCallBindingFunction(
        parentHandle: Long,
        name: String,
        args: Array<Any?>,
    ): Any? = withBindingCallback(this) {
        ensureNotClosed()
        if (pollInterrupt()) throw QuickJsInterruptedException("Evaluation was interrupted.")
        countingHostCall(runtime) {
            if (parentHandle == JsObjectHandle.globalThis.nativeHandle) {
                val binding = globalFunctions[name] ?: qjsError("Global function '$name' not found.")
                when (binding) {
                    is AsyncFunctionBinding<*> -> invokeAsyncFunction(args) { binding.invoke(it) }
                    is FunctionBinding<*> -> binding.invoke(args)
                    is ObjectBinding -> qjsError("Unexpected object binding, require a function binding.")
                }
            } else {
                val binding = objectBindings[parentHandle] ?: qjsError("Parent not found.")
                binding.invoke(name, args)
            }
        }
    }

    internal fun setUnhandledPromiseRejection(promiseId: Long, reason: Any?) {
        if (isClosed) return
        val exception = reason as? Throwable ?: QuickJsException(reason.toString())
        val session = currentEvaluationSession
        jobsMutex.withLockSync {
            if (session == null) {
                if (evalException == null) evalException = exception
            } else {
                val evaluation = session.evaluations[promiseId]
                if (evaluation != null) {
                    if (evaluation.exception == null) evaluation.exception = exception
                } else if (promiseId !in session.unhandledRejections) {
                    session.unhandledRejections[promiseId] = exception
                }
            }
        }
        signalRuntimeProgress()
    }

    internal fun clearHandledPromiseRejection(promiseId: Long) {
        if (isClosed) return
        val session = currentEvaluationSession
        jobsMutex.withLockSync {
            if (session == null) evalException = null
            else {
                session.evaluations[promiseId]?.exception = null
                session.unhandledRejections.remove(promiseId)
            }
        }
    }

    private inline fun <T> withEvaluationSession(
        session: EvaluationSession,
        block: () -> T,
    ): T {
        val previous = currentEvaluationSession
        currentEvaluationSession = session
        return try {
            block()
        } finally {
            currentEvaluationSession = previous
        }
    }

    private fun signalRuntimeProgress() {
        runtimeProgress.update { it + 1 }
    }

    private data class AsyncJob(
        val job: Job,
        val session: EvaluationSession,
    )

    private data class EvaluationState(
        val promiseId: Long,
        var exception: Throwable? = null,
    )

    private class EvaluationSession(
        key: CoroutineContext.Key<EvaluationSession>,
        /** The sessions of the other instances that the evaluation of this session is nested in. */
        val outerSessions: CoroutineContext,
    ) : AbstractCoroutineContextElement(key) {
        val evaluations = mutableMapOf<Long, EvaluationState>()
        val unhandledRejections = linkedMapOf<Long, Throwable>()

        /**
         * Set when the evaluation that this session was made for has ended. Its host functions
         * were cancelled then, and an evaluation that one of them still makes must not run: no
         * time limit and no cancellation would apply to it any more. Guarded by [jsMutex].
         */
        var ended = false
    }

    /**
     * The sessions a context carries. Asked for at the start of a root evaluation, they are those
     * of the other instances this evaluation is nested in. Its async functions run with them too,
     * so that an evaluation they start on one of those instances is still found to be nested there.
     */
    private fun CoroutineContext.evaluationSessions(): CoroutineContext =
        fold(EmptyCoroutineContext as CoroutineContext) { sessions, element ->
            if (element is EvaluationSession) sessions + element else sessions
        }

    actual companion object {
        @Throws(QuickJsException::class)
        actual fun create(jobDispatcher: CoroutineDispatcher): QuickJs {
            return QuickJs(
                jobDispatcher = jobDispatcher,
                moduleLoader = null,
            )
        }

        @Throws(QuickJsException::class)
        actual fun create(
            jobDispatcher: CoroutineDispatcher,
            moduleLoader: ModuleLoader,
        ): QuickJs {
            return QuickJs(
                jobDispatcher = jobDispatcher,
                moduleLoader = moduleLoader,
            )
        }
    }
}

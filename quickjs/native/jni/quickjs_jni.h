#ifndef QJS_KT_JNI_H
#define QJS_KT_JNI_H

#include <pthread.h>
#include "cvector.h"
#include "quickjs.h"
#include "jni.h"

/**
 * A call of an async function that is not settled yet: its promise and the functions that
 * resolve and reject it.
 */
typedef struct {
    JSValue promise;
    /** JS_UNDEFINED when the slot is free. */
    JSValue resolve;
    JSValue reject;
    /**
     * Number of calls the slot has held before. It is part of the handles of a call, so they
     * are refused once the call is over, also when the slot holds another call by then.
     */
    uint32_t generation;
} AsyncCall;

/**
 * Global objects for the wrapped runtime.
 */
typedef struct {
    /**
     * The owning QuickJs instance used by the synchronous module loader.
     */
    jobject module_loader_host;
    /** QuickJs.normalizeModule(String, String) method used by the module normalizer. */
    jmethodID normalize_module_method;
    /** QuickJs.loadModule(String, int) method used by the module loader. */
    jmethodID load_module_method;
    /** QuickJs.getModuleSource(Object) content accessor. */
    jmethodID get_module_source_method;
    /** QuickJs.getModuleBytecode(Object) content accessor. */
    jmethodID get_module_bytecode_method;
    /** QuickJs.getModuleText(Object) content accessor. */
    jmethodID get_module_text_method;
    /** QuickJs.getModuleJson(Object) content accessor. */
    jmethodID get_module_json_method;
    /** QuickJs.getModuleBytes(Object) content accessor. */
    jmethodID get_module_bytes_method;
    /** QuickJs.onModuleCompiled(String, ByteArray) notification callback. */
    jmethodID on_module_compiled_method;
    /** QuickJs.onModuleLoadFailed(String, int) failure callback. */
    jmethodID on_module_load_failed_method;
    /** Monotonic counter used to suppress parent notifications after a nested failure. */
    uint64_t module_load_failure_version;
    /** Whether the configured module loader has a custom normalizer. */
    int has_module_normalizer;
    /** Opaque pointer to the runtime QjsInterruptState. */
    void *interrupt_state;
    /**
     * Some JS values, used by C functions.
     */
    cvector_vector_type(JSValue)managed_js_values;
    /**
     * Defined JS objects, keep them to support nested define.
     */
    cvector_vector_type(JSValue)defined_js_objects;
    /**
     * Calls of async functions that are not settled yet. A call is released when it is
     * settled, or when its evaluation ends, and its slot is used again.
     */
    cvector_vector_type(AsyncCall)async_calls;
    /**
     * Indices of the free slots of async_calls.
     */
    cvector_vector_type(uint32_t)free_async_calls;
    /**
     * Global JNI refs.
     */
    cvector_vector_type(jobject)global_object_refs;
    /**
     * Result promises of eval calls. The index is exposed to Kotlin as an evaluation handle.
     */
    cvector_vector_type(JSValue)evaluate_result_promises;
    /**
     * Whether the corresponding evaluation result slot is reserved by Kotlin.
     */
    cvector_vector_type(uint8_t)evaluate_result_active;
    /**
     * How many host functions (function, getter and setter bindings) are running right now, one
     * inside the other. While it is not zero, the script that called them is still on the stack,
     * and the place the stack limit is counted from must stay where it is.
     */
    int host_call_depth;
    /**
     * The mutex which is used to protect the JS stack in a multi-threaded environment.
     * Scopes with a JS_UpdateStackTop() call are required to be locked.
     */
    pthread_mutex_t js_mutex;
} Globals;

#endif //QJS_KT_JNI_H

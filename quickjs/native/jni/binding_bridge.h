#ifndef QJS_KT_JS_BINDING_BRIDGE_H
#define QJS_KT_JS_BINDING_BRIDGE_H

#include "jni.h"
#include "quickjs.h"
#include "cvector.h"
#include "quickjs_jni.h"

/**
 * Define a JavaScript object. It will be attached to the parent if the parent is not null,
 * otherwise, it will be attached to 'globalThis'.
 */
JSValue define_js_object(JNIEnv *env, JSContext *context,
                         Globals *globals,
                         jobject call_host,
                         JSValue *parent,
                         int64_t handle,
                         jstring name,
                         jobjectArray properties,
                         jobjectArray function_names);


/**
 * Define a JavaScript function. It will be attached to 'globalThis'.
 */
void define_js_function(JNIEnv *env, JSContext *context,
                        Globals *globals,
                        jobject call_host,
                        jstring name,
                        jboolean is_async);

/**
 * Find the pending async call that a resolve or reject handle belongs to. Returns NULL if the
 * call is over: its handles are not valid anymore.
 */
AsyncCall *find_async_call(Globals *globals, int64_t handle);

/**
 * Free the promise and the resolving functions of a pending async call, and its slot.
 */
void release_async_call(JSContext *context, Globals *globals, AsyncCall *call);

/**
 * Release all pending async calls.
 */
void release_async_calls(JSContext *context, Globals *globals);

#endif //QJS_KT_JS_BINDING_BRIDGE_H

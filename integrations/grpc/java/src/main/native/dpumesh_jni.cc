// JNI binding of the stream C ABI (integrations/grpc/cpp/include/
// dpumesh_stream.h) for io.dpumesh.grpc.NativeBridge. Runtime threads attach
// to the JVM on their first upcall and detach when they exit.
#include <errno.h>
#include <jni.h>
#include <pthread.h>

#include <cstring>
#include <string>

#include "dpumesh_stream_binding.h"

namespace {

// A bound stream and the Java StreamSink it reports to, freed by the stream's
// last callback.
struct BoundStream {
  dms_stream* handle;
  jobject sink;  // global reference
};

dpumesh::StreamApi g_api;
JavaVM* g_vm;
pthread_key_t g_detach_key;
jclass g_bridge;  // global reference
jmethodID g_on_accept;
jmethodID g_on_connect;
jmethodID g_allocate;
jmethodID g_received;
jmethodID g_writable;
jmethodID g_eof;
jmethodID g_error;

void DetachOnExit(void* /*env*/) { g_vm->DetachCurrentThread(); }

// The JNIEnv of a runtime thread, attached as a daemon on first use.
JNIEnv* AttachedEnv() {
  JNIEnv* env = nullptr;
  if (g_vm->GetEnv(reinterpret_cast<void**>(&env), JNI_VERSION_1_8) == JNI_OK) {
    return env;
  }
  JavaVMAttachArgs args{JNI_VERSION_1_8, const_cast<char*>("dpumesh-runtime"),
                        nullptr};
  if (g_vm->AttachCurrentThreadAsDaemon(reinterpret_cast<void**>(&env),
                                        &args) != JNI_OK) {
    return nullptr;
  }
  pthread_setspecific(g_detach_key, env);
  return env;
}

// Prints and clears a pending Java exception; true when there was one.
bool ClearException(JNIEnv* env) {
  if (!env->ExceptionCheck()) return false;
  env->ExceptionDescribe();
  env->ExceptionClear();
  return true;
}

void ThrowIoException(JNIEnv* env, const std::string& message) {
  const jclass io_exception = env->FindClass("java/io/IOException");
  if (io_exception != nullptr) env->ThrowNew(io_exception, message.c_str());
}

// ---- stream callbacks, on a reactor thread ----

jobject SinkOf(void* ctx) { return static_cast<BoundStream*>(ctx)->sink; }

void* OnRecvAlloc(void* ctx, size_t len) {
  JNIEnv* const env = AttachedEnv();
  if (env == nullptr) return nullptr;
  const jobject buffer =
      env->CallObjectMethod(SinkOf(ctx), g_allocate, static_cast<jint>(len));
  if (ClearException(env) || buffer == nullptr) return nullptr;
  void* const address = env->GetDirectBufferAddress(buffer);
  env->DeleteLocalRef(buffer);
  return address;
}

int OnRecv(void* ctx, void* /*buf*/, size_t len) {
  JNIEnv* const env = AttachedEnv();
  if (env == nullptr) return DMS_RECV_OK;
  const jboolean hold =
      env->CallBooleanMethod(SinkOf(ctx), g_received, static_cast<jint>(len));
  if (ClearException(env)) return DMS_RECV_OK;
  return hold ? DMS_RECV_HOLD : DMS_RECV_OK;
}

void CallSink(void* ctx, jmethodID method) {
  JNIEnv* const env = AttachedEnv();
  if (env == nullptr) return;
  env->CallVoidMethod(SinkOf(ctx), method);
  ClearException(env);
}

void OnWritable(void* ctx) { CallSink(ctx, g_writable); }
void OnEof(void* ctx) { CallSink(ctx, g_eof); }

void OnError(void* ctx, int err, const char* message) {
  JNIEnv* const env = AttachedEnv();
  if (env == nullptr) return;
  const jstring text = env->NewStringUTF(message);
  env->CallVoidMethod(SinkOf(ctx), g_error, static_cast<jint>(err), text);
  ClearException(env);
  env->DeleteLocalRef(text);
}

void OnReleased(void* ctx) {
  auto* const stream = static_cast<BoundStream*>(ctx);
  if (JNIEnv* const env = AttachedEnv()) env->DeleteGlobalRef(stream->sink);
  delete stream;
}

const dms_stream_callbacks kCallbacks = {OnRecvAlloc, OnRecv,  OnWritable,
                                         OnEof,       OnError, OnReleased};

// ---- runtime callbacks, on the callback thread ----

void OnAccept(void* /*ctx*/, dms_stream* stream) {
  JNIEnv* const env = AttachedEnv();
  if (env == nullptr) {
    g_api.stream_abort(stream);
    return;
  }
  env->CallStaticVoidMethod(g_bridge, g_on_accept,
                            reinterpret_cast<jlong>(stream));
  if (ClearException(env)) g_api.stream_abort(stream);
}

// `ctx` is the Java side's request number.
void OnConnect(void* ctx, dms_stream* stream, int err, const char* message) {
  JNIEnv* const env = AttachedEnv();
  if (env == nullptr) {
    if (stream != nullptr) g_api.stream_abort(stream);
    return;
  }
  const jstring text =
      message != nullptr ? env->NewStringUTF(message) : nullptr;
  env->CallStaticVoidMethod(
      g_bridge, g_on_connect, reinterpret_cast<jlong>(ctx),
      reinterpret_cast<jlong>(stream), static_cast<jint>(err), text);
  if (ClearException(env) && stream != nullptr) g_api.stream_abort(stream);
  if (text != nullptr) env->DeleteLocalRef(text);
}

dms_runtime* RuntimeOf(jlong runtime) {
  return reinterpret_cast<dms_runtime*>(runtime);
}
dms_stream* HandleOf(jlong bound_stream) {
  return reinterpret_cast<BoundStream*>(bound_stream)->handle;
}

}  // namespace

// Defines the native method `name` of NativeBridge.
#define NATIVE_METHOD(type, name) \
  extern "C" JNIEXPORT type JNICALL Java_io_dpumesh_grpc_NativeBridge_##name

extern "C" JNIEXPORT jint JNICALL JNI_OnLoad(JavaVM* vm, void* /*reserved*/) {
  g_vm = vm;
  pthread_key_create(&g_detach_key, DetachOnExit);
  JNIEnv* env = nullptr;
  if (vm->GetEnv(reinterpret_cast<void**>(&env), JNI_VERSION_1_8) != JNI_OK) {
    return JNI_ERR;
  }
  const jclass bridge = env->FindClass("io/dpumesh/grpc/NativeBridge");
  const jclass sink = env->FindClass("io/dpumesh/grpc/NativeBridge$StreamSink");
  if (bridge == nullptr || sink == nullptr) return JNI_ERR;
  g_bridge = static_cast<jclass>(env->NewGlobalRef(bridge));
  g_on_accept = env->GetStaticMethodID(bridge, "onAccept", "(J)V");
  g_on_connect =
      env->GetStaticMethodID(bridge, "onConnect", "(JJILjava/lang/String;)V");
  g_allocate = env->GetMethodID(sink, "allocate", "(I)Ljava/nio/ByteBuffer;");
  g_received = env->GetMethodID(sink, "received", "(I)Z");
  g_writable = env->GetMethodID(sink, "writable", "()V");
  g_eof = env->GetMethodID(sink, "eof", "()V");
  g_error = env->GetMethodID(sink, "error", "(ILjava/lang/String;)V");
  return ClearException(env) ? JNI_ERR : JNI_VERSION_1_8;
}

NATIVE_METHOD(jlong, openRuntime)(JNIEnv* env, jclass) {
  std::string load_error;
  if (!g_api.Load(&load_error)) {
    ThrowIoException(env, load_error);
    return 0;
  }
  char err[256] = {0};
  dms_runtime* const runtime = g_api.runtime_open(err, sizeof(err));
  if (runtime == nullptr) {
    ThrowIoException(env, std::string("DPUMesh runtime: ") + err);
  }
  return reinterpret_cast<jlong>(runtime);
}

NATIVE_METHOD(void, closeRuntime)(JNIEnv*, jclass, jlong runtime) {
  g_api.runtime_close(RuntimeOf(runtime));
}

NATIVE_METHOD(jint, runtimePostMax)(JNIEnv*, jclass, jlong runtime) {
  return static_cast<jint>(g_api.runtime_post_max(RuntimeOf(runtime)));
}

NATIVE_METHOD(jint, setListening)
(JNIEnv*, jclass, jlong runtime, jboolean listening) {
  return g_api.listen(RuntimeOf(runtime), listening ? OnAccept : nullptr,
                      nullptr);
}

NATIVE_METHOD(void, startConnect)
(JNIEnv* env, jclass, jlong runtime, jstring service, jlong request) {
  const char* const target = env->GetStringUTFChars(service, nullptr);
  g_api.connect(RuntimeOf(runtime), target, OnConnect,
                reinterpret_cast<void*>(request));
  env->ReleaseStringUTFChars(service, target);
}

NATIVE_METHOD(jlong, bindStream)
(JNIEnv* env, jclass, jlong handle, jobject sink) {
  auto* const stream = new BoundStream{reinterpret_cast<dms_stream*>(handle),
                                       env->NewGlobalRef(sink)};
  const int result = g_api.stream_bind(stream->handle, &kCallbacks, stream);
  if (result == 0) return reinterpret_cast<jlong>(stream);
  g_api.stream_abort(stream->handle);
  env->DeleteGlobalRef(stream->sink);
  delete stream;
  ThrowIoException(
      env, std::string("dms_stream_bind failed: ") + std::strerror(-result));
  return 0;
}

NATIVE_METHOD(jint, writeDirect)
(JNIEnv* env, jclass, jlong stream, jobject buffer, jint offset, jint length) {
  auto* const bytes = static_cast<char*>(env->GetDirectBufferAddress(buffer));
  if (bytes == nullptr) return -EINVAL;
  return static_cast<jint>(
      g_api.stream_write(HandleOf(stream), bytes + offset, length));
}

NATIVE_METHOD(jint, writeArray)
(JNIEnv* env, jclass, jlong stream, jbyteArray array, jint offset,
 jint length) {
  auto* const bytes =
      static_cast<char*>(env->GetPrimitiveArrayCritical(array, nullptr));
  if (bytes == nullptr) return -ENOMEM;
  const ssize_t written =
      g_api.stream_write(HandleOf(stream), bytes + offset, length);
  env->ReleasePrimitiveArrayCritical(array, bytes, JNI_ABORT);
  return static_cast<jint>(written);
}

NATIVE_METHOD(void, resumeReceive)(JNIEnv*, jclass, jlong stream) {
  g_api.stream_resume(HandleOf(stream));
}

NATIVE_METHOD(void, closeStream)(JNIEnv*, jclass, jlong stream) {
  g_api.stream_close(HandleOf(stream));
}

NATIVE_METHOD(void, abortUnbound)(JNIEnv*, jclass, jlong handle) {
  g_api.stream_abort(reinterpret_cast<dms_stream*>(handle));
}

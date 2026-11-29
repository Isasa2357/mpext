#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <atomic>
#include <cstdint>
#ifdef _WIN32
#include <process.h>
#define current_pid _getpid
#else
#include <unistd.h>
#define current_pid getpid
#endif

using Word = std::uint32_t;
using Atomic = std::atomic_ref<Word>;
static_assert(Atomic::is_always_lock_free, "shared atomic words must be hardware lock-free");
constexpr int stride = 64 / sizeof(Word);
constexpr auto capsule_name = "mpext.slot_atomic.binding";

// The mapping is shared. The binding and slot assignment cache are process-local.
struct Binding {
    Py_buffer view;
    Word *words;
    int slots;
    long pid;
    int local_slot;
    Atomic writers() { return Atomic(words[0]); }
    Atomic waiting() { return Atomic(words[1]); } // zero or slot index + 1
    Atomic reader(int slot) { return Atomic(words[(Py_ssize_t(slot) + 1) * stride]); }
    int slot_for_process() {
        long self = current_pid();
        if (pid != self) {
            local_slot = Atomic(words[2]).fetch_add(1) % slots;
            pid = self;
        }
        return local_slot;
    }
    bool leave(int slot) {
        return reader(slot).fetch_sub(1) == 1 && waiting().load() == Word(slot + 1);
    }
};

static Binding *binding(PyObject *capsule) {
    return static_cast<Binding *>(PyCapsule_GetPointer(capsule, capsule_name));
}

static void destroy(PyObject *capsule) {
    auto *s = binding(capsule);
    PyBuffer_Release(&s->view);
    delete s;
}

static PyObject *bind_buffer(PyObject *, PyObject *args) {
    PyObject *buffer;
    int slots;
    if (!PyArg_ParseTuple(args, "Oi", &buffer, &slots)) return nullptr;
    auto *s = new(std::nothrow) Binding{};
    if (!s) return PyErr_NoMemory();
    if (PyObject_GetBuffer(buffer, &s->view, PyBUF_WRITABLE | PyBUF_C_CONTIGUOUS) < 0) {
        delete s;
        return nullptr;
    }
    if (slots < 1 || (static_cast<unsigned long long>(slots) + 1) * 64 !=
            static_cast<unsigned long long>(s->view.len) ||
            reinterpret_cast<std::uintptr_t>(s->view.buf) % Atomic::required_alignment) {
        PyBuffer_Release(&s->view);
        delete s;
        return PyErr_Format(PyExc_ValueError, "invalid shared slot storage");
    }
    s->words = static_cast<Word *>(s->view.buf);
    s->slots = slots;
    auto *capsule = PyCapsule_New(s, capsule_name, destroy);
    if (!capsule) {
        PyBuffer_Release(&s->view);
        delete s;
    }
    return capsule;
}

// Result: 1 = admitted, 0 = blocked, -1 = blocked and must notify the drainer.
static PyObject *try_read(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    if (s->writers().load()) return PyLong_FromLong(0);
    int slot = s->slot_for_process();
    s->reader(slot).fetch_add(1);
    if (!s->writers().load()) return PyLong_FromLong(1);
    return PyLong_FromLong(s->leave(slot) ? -1 : 0);
}

static PyObject *enter_under_monitor(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    s->reader(s->slot_for_process()).fetch_add(1);
    Py_RETURN_NONE;
}

static PyObject *end_read(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    return PyBool_FromLong(s->leave(s->local_slot));
}

static PyObject *register_writer(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    s->writers().fetch_add(1);
    Py_RETURN_NONE;
}

static PyObject *unregister_writer(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    return PyBool_FromLong(s->writers().fetch_sub(1) == 1);
}

static PyObject *has_writer(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    return PyBool_FromLong(s->writers().load() != 0);
}

static PyObject *arm_drain(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    for (int slot = 0; slot < s->slots; ++slot) {
        if (s->reader(slot).load()) {
            s->waiting().store(slot + 1);
            Py_RETURN_TRUE;
        }
    }
    Py_RETURN_FALSE;
}

static PyObject *still_draining(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    Word target = s->waiting().load();
    return PyBool_FromLong(target && s->reader(target - 1).load());
}

static PyObject *disarm(PyObject *, PyObject *capsule) {
    auto *s = binding(capsule);
    if (!s) return nullptr;
    s->waiting().store(0);
    Py_RETURN_NONE;
}

static PyMethodDef methods[] = {
    {"bind", bind_buffer, METH_VARARGS, nullptr},
    {"try_read", try_read, METH_O, nullptr},
    {"enter_under_monitor", enter_under_monitor, METH_O, nullptr},
    {"end_read", end_read, METH_O, nullptr},
    {"register_writer", register_writer, METH_O, nullptr},
    {"unregister_writer", unregister_writer, METH_O, nullptr},
    {"has_writer", has_writer, METH_O, nullptr},
    {"arm_drain", arm_drain, METH_O, nullptr},
    {"still_draining", still_draining, METH_O, nullptr},
    {"disarm", disarm, METH_O, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
static PyModuleDef module = {PyModuleDef_HEAD_INIT, "_slot_atomic", nullptr, -1, methods};
PyMODINIT_FUNC PyInit__slot_atomic() { return PyModule_Create(&module); }

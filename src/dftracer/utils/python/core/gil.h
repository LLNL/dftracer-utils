// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_GIL_H
#define DFTRACER_UTILS_PYTHON_CORE_GIL_H

#include <Python.h>

namespace dftracer::utils::python::core {

/// True when this thread holds the GIL, of the main interpreter or a
/// sub-interpreter. PyGILState_Check() always says yes once the process has
/// made a sub-interpreter.
inline bool holds_gil() {
#if PY_VERSION_HEX >= 0x030D0000
    return PyThreadState_GetUnchecked() != nullptr;
#elif PY_VERSION_HEX >= 0x030C0000
    return _PyThreadState_UncheckedGet() != nullptr;
#else
    // The current state is that of any thread here. A thread with no state of
    // its own must not read it, because its owner can free it.
    const PyThreadState *mine = PyGILState_GetThisThreadState();
    if (mine == nullptr) return false;
    const PyThreadState *current = _PyThreadState_UncheckedGet();
    return current != nullptr && current->thread_id == mine->thread_id;
#endif
}

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_GIL_H

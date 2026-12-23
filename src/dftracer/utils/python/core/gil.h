// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_GIL_H
#define DFTRACER_UTILS_PYTHON_CORE_GIL_H

#include <Python.h>

namespace dftracer::utils::python::core {

/// True when this thread holds the GIL. PyGILState_Check() always says yes once
/// the process has made a sub-interpreter.
inline bool holds_gil() {
#if PY_VERSION_HEX >= 0x030D0000
    return PyThreadState_GetUnchecked() != nullptr;
#elif PY_VERSION_HEX >= 0x030C0000
    return _PyThreadState_UncheckedGet() != nullptr;
#else
    // The current state can be that of another thread, which may free it, so
    // it is compared and never read. A state that a sub-interpreter gave this
    // thread does not count.
    const PyThreadState *mine = PyGILState_GetThisThreadState();
    return mine != nullptr && mine == _PyThreadState_UncheckedGet();
#endif
}

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_GIL_H

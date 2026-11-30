"""Compile an amd64 seccomp filter for offline source trials at image build time."""
import ctypes
import errno
import sys


def build(path):
    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_export_bpf.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    context = lib.seccomp_init(0x7FFF0000)  # SCMP_ACT_ALLOW
    if not context:
        raise MemoryError("Cannot initialize seccomp")
    try:
        for name in (
            "socket", "connect", "bind", "sendto", "sendmsg", "sendmmsg",
            "io_uring_setup", "ptrace", "process_vm_readv", "process_vm_writev",
            "pidfd_getfd", "open_by_handle_at", "mount", "unshare", "setns", "bpf",
            "link", "linkat", "symlink", "symlinkat", "keyctl", "add_key", "request_key",
        ):
            number = lib.seccomp_syscall_resolve_name(name.encode())
            if number < 0 or lib.seccomp_rule_add(context, 0x00050000 | errno.EPERM, number, 0):
                raise RuntimeError(f"Cannot build seccomp rule for {name}")
        with open(path, "wb") as stream:
            if lib.seccomp_export_bpf(context, stream.fileno()):
                raise RuntimeError("Cannot export seccomp filter")
    finally:
        lib.seccomp_release(context)


if __name__ == "__main__":
    build(sys.argv[1])

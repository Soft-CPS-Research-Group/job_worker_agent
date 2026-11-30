"""Compile an amd64 seccomp filter for offline source trials at image build time."""
import ctypes
import errno
import socket
import sys


class ArgComparison(ctypes.Structure):
    _fields_ = [
        ("arg", ctypes.c_uint), ("op", ctypes.c_int),
        ("datum_a", ctypes.c_uint64), ("datum_b", ctypes.c_uint64),
    ]


def build(path):
    lib = ctypes.CDLL("libseccomp.so.2")
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_rule_add.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint]
    lib.seccomp_rule_add_array.argtypes = [
        ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint,
        ctypes.POINTER(ArgComparison),
    ]
    lib.seccomp_export_bpf.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    context = lib.seccomp_init(0x7FFF0000)  # SCMP_ACT_ALLOW
    if not context:
        raise MemoryError("Cannot initialize seccomp")
    try:
        # CUDA's UVM driver binds a private Unix seqpacket listener during
        # cuInit. The process can neither connect to nor accept any peer.
        deny = 0x00050000 | errno.EPERM
        socket_nr = lib.seccomp_syscall_resolve_name(b"socket")
        for index, value in enumerate((socket.AF_UNIX, socket.SOCK_SEQPACKET | socket.SOCK_CLOEXEC, 0)):
            different = ArgComparison(index, 1, value, 0)  # SCMP_CMP_NE
            if socket_nr < 0 or lib.seccomp_rule_add_array(context, deny, socket_nr, 1, ctypes.byref(different)):
                raise RuntimeError("Cannot restrict socket creation for CUDA")
        for name in (
            "connect", "accept", "accept4", "sendto", "sendmsg", "sendmmsg",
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

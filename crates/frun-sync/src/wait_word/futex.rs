use std::sync::atomic::AtomicU32;
pub(super) fn wait(addr: &AtomicU32, expected: u32) {
    futex(addr, libc::FUTEX_WAIT, expected)
}
pub(super) fn wake(addr: &AtomicU32) {
    futex(addr, libc::FUTEX_WAKE, 1)
}
#[cold]
fn futex(addr: &AtomicU32, op: i32, val: u32) {
    // SAFETY: Linux waits on an aligned live u32. The kernel
    // compares it atomically and retains no pointer after return.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_futex,
            addr.as_ptr(),
            op | libc::FUTEX_PRIVATE_FLAG,
            val,
            std::ptr::null::<libc::timespec>(),
            0usize,
            0usize,
        )
    };
    if rc < 0
        && !(op == libc::FUTEX_WAIT
            && matches!(
                std::io::Error::last_os_error().raw_os_error(),
                Some(libc::EAGAIN | libc::EINTR)
            ))
    {
        // Unwinding through removal could leave a dangling node.
        std::process::abort();
    }
}

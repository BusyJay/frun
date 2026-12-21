//! Select the release policy once per timer service, outside the worker path.
//! The dynamic loader can identify the C heap but not a private Rust allocator.

#[cfg(any(feature = "custom-allocator", target_feature = "crt-static", miri))]
pub(super) fn uses_glibc() -> bool {
    false
}

#[cfg(not(any(feature = "custom-allocator", target_feature = "crt-static", miri)))]
pub(super) fn uses_glibc() -> bool {
    use std::{ffi::CStr, mem::MaybeUninit, ptr::NonNull};

    fn image(name: &CStr) -> Option<NonNull<libc::c_void>> {
        // SAFETY: RTLD_DEFAULT searches the default scope and name is a
        // live NUL-terminated string. Never call or dereference the result.
        let symbol = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
        let mut info = MaybeUninit::<libc::Dl_info>::uninit();
        // SAFETY: dladdr accepts an address for lookup and a writable
        // Dl_info. Only read the structure on successful initialization.
        if symbol.is_null() || unsafe { libc::dladdr(symbol, info.as_mut_ptr()) } == 0 {
            return None;
        }
        // SAFETY: dladdr succeeded. Only compare the loaded image bases.
        NonNull::new(unsafe { info.assume_init() }.dli_fbase)
    }

    // Look up the actual providers instead of comparing PLT stubs or
    // relying on the name of a preloaded library.
    same_provider(
        image(c"gnu_get_libc_version"),
        image(c"malloc"),
        image(c"free"),
    )
}

#[cfg(not(any(feature = "custom-allocator", target_feature = "crt-static", miri)))]
fn same_provider<T: Eq>(glibc: Option<T>, malloc: Option<T>, free: Option<T>) -> bool {
    glibc.is_some() && malloc == glibc && free == glibc
}

#[cfg(all(
    test,
    not(any(feature = "custom-allocator", target_feature = "crt-static", miri))
))]
#[test]
fn only_an_identified_glibc_pair_enables_serialization() {
    let libc = Some(1);
    let other = Some(2);
    assert!(same_provider(libc, libc, libc));
    assert!(!same_provider(libc, other, other));
    assert!(!same_provider(libc, libc, other));
    assert!(!same_provider(libc, other, libc));
    assert!(!same_provider(None, libc, libc));
    assert!(!same_provider(libc, None, libc));
    assert!(!same_provider(libc, libc, None));
    assert!(!same_provider::<usize>(None, None, None));
}

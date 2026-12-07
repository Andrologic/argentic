//! Additional path restrictions, installed inside Bubblewrap before the shell starts.

use std::{
    ffi::{c_int, c_long, c_ulong, c_void, OsString},
    fs::{File, OpenOptions},
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::OpenOptionsExt,
    },
    path::Path,
    ptr,
};

// The relay is built directly with rustc and has no libc crate dependency.
// The Linux x86-64 and arm64 syscall tables use the same Landlock numbers.
const CREATE_RULESET: c_long = 444;
const ADD_RULE: c_long = 445;
const RESTRICT_SELF: c_long = 446;
const CREATE_RULESET_VERSION: c_int = 1;
const RULE_PATH_BENEATH: c_int = 1;
const PR_SET_NO_NEW_PRIVS: c_int = 38;
const O_PATH: c_int = 0o10000000;
const ENOSYS: c_int = 38;
const EOPNOTSUPP: c_int = 95;

const EXECUTE: u64 = 1 << 0;
const WRITE_FILE: u64 = 1 << 1;
const READ_FILE: u64 = 1 << 2;
const READ_DIR: u64 = 1 << 3;
const REMOVE_DIR: u64 = 1 << 4;
const REMOVE_FILE: u64 = 1 << 5;
const MAKE_CHAR: u64 = 1 << 6;
const MAKE_DIR: u64 = 1 << 7;
const MAKE_REG: u64 = 1 << 8;
const MAKE_SOCK: u64 = 1 << 9;
const MAKE_FIFO: u64 = 1 << 10;
const MAKE_BLOCK: u64 = 1 << 11;
const MAKE_SYM: u64 = 1 << 12;
const REFER: u64 = 1 << 13;
const TRUNCATE: u64 = 1 << 14;
const READ: u64 = EXECUTE | READ_FILE | READ_DIR;
const DEVICE_WRITE: u64 = READ_FILE | WRITE_FILE | TRUNCATE;
const SCRATCH: u64 = READ
    | DEVICE_WRITE
    | REMOVE_DIR
    | REMOVE_FILE
    | MAKE_DIR
    | MAKE_REG
    | MAKE_SOCK
    | MAKE_FIFO
    | MAKE_SYM
    | REFER;

extern "C" {
    fn syscall(number: c_long, ...) -> c_long;
    fn prctl(option: c_int, ...) -> c_int;
}

#[repr(C, packed)]
struct PathBeneath {
    allowed_access: u64,
    parent_fd: c_int,
}

fn checked(result: c_long) -> io::Result<c_long> {
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result)
    }
}

fn add(ruleset: &File, path: &Path, access: u64, handled: u64, optional: bool) -> io::Result<()> {
    let target = match OpenOptions::new()
        .read(true)
        .custom_flags(O_PATH)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if optional && error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let allowed_access = if target.metadata()?.is_dir() {
        access
    } else {
        access & (EXECUTE | READ_FILE | WRITE_FILE | TRUNCATE)
    } & handled;
    let rule = PathBeneath {
        allowed_access,
        parent_fd: target.as_raw_fd(),
    };
    // Both descriptors and the packed kernel rule remain valid for the call.
    checked(unsafe {
        syscall(
            ADD_RULE,
            ruleset.as_raw_fd(),
            RULE_PATH_BENEATH,
            &rule as *const PathBeneath,
            0,
        )
    })?;
    Ok(())
}

/// Returns false when the kernel does not support or enable Landlock.
/// On a kernel that advertises the ABI, any setup failure is fatal.
pub(super) fn restrict(read_only: &[OsString], writable: &[OsString]) -> io::Result<bool> {
    let version = checked(unsafe {
        syscall(
            CREATE_RULESET,
            ptr::null::<c_void>(),
            0usize,
            CREATE_RULESET_VERSION,
        )
    });
    let abi = match version {
        Ok(abi) => abi,
        Err(error) if matches!(error.raw_os_error(), Some(ENOSYS | EOPNOTSUPP)) => {
            return Ok(false)
        }
        Err(error) => return Err(error),
    };
    let mut handled = (SCRATCH & !(TRUNCATE | REFER)) | MAKE_CHAR | MAKE_BLOCK;
    if abi >= 2 {
        handled |= REFER;
    }
    if abi >= 3 {
        handled |= TRUNCATE;
    }
    // The original ruleset layout contains only handled_access_fs. The kernel
    // interprets fields added in newer ABIs as zero when passed this size.
    let fd = checked(unsafe {
        syscall(
            CREATE_RULESET,
            &handled as *const u64,
            std::mem::size_of_val(&handled),
            0,
        )
    })?;
    let ruleset = unsafe { File::from_raw_fd(fd as c_int) };
    // The sandbox mount namespace controls which names are visible. Allow
    // listing those directories without opening or executing their files.
    add(&ruleset, Path::new("/"), READ_DIR, handled, false)?;
    for path in read_only {
        add(&ruleset, Path::new(path), READ, handled, true)?;
    }
    for path in writable {
        add(&ruleset, Path::new(path), SCRATCH, handled, false)?;
    }
    for device in [
        "/dev/null",
        "/dev/zero",
        "/dev/full",
        "/dev/tty",
        "/dev/pts",
    ] {
        add(&ruleset, Path::new(device), DEVICE_WRITE, handled, true)?;
    }
    checked(unsafe {
        prctl(
            PR_SET_NO_NEW_PRIVS,
            1 as c_ulong,
            0 as c_ulong,
            0 as c_ulong,
            0 as c_ulong,
        )
    } as c_long)?;
    checked(unsafe { syscall(RESTRICT_SELF, ruleset.as_raw_fd(), 0) })?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, thread};

    #[test]
    fn declared_roots_keep_distinct_read_and_write_access() -> io::Result<()> {
        let fixture = tempfile::tempdir()?;
        let read_only = fixture.path().join("read-only");
        let writable = fixture.path().join("writable");
        let private = fixture.path().join("private.txt");
        fs::create_dir(&read_only)?;
        fs::create_dir(&writable)?;
        fs::write(read_only.join("note.txt"), "readable")?;
        fs::write(&private, "outside the declared roots")?;
        let parent = fixture.path().to_owned();

        thread::spawn(move || {
            let enforced = restrict(
                &[read_only.clone().into_os_string()],
                &[writable.clone().into_os_string()],
            )?;
            if !enforced {
                assert_ne!(
                    std::env::var("ARGENTIC_REQUIRE_LANDLOCK").as_deref(),
                    Ok("1")
                );
                return Ok(());
            }
            assert_eq!(fs::read_to_string(read_only.join("note.txt"))?, "readable");
            assert!(fs::read_dir(parent)?
                .filter_map(Result::ok)
                .any(|entry| entry.file_name() == "private.txt"));
            let error = fs::write(read_only.join("new.txt"), "read-only").unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
            assert_eq!(
                fs::read(private).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            fs::write(writable.join("new.txt"), "writable")?;
            Ok(())
        })
        .join()
        .map_err(|_| io::Error::other("Landlock test thread panicked"))?
    }
}

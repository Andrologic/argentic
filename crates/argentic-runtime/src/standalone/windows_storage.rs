use std::{
    ffi::{c_void, OsStr},
    fs::{File, OpenOptions},
    io,
    os::windows::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Path, PathBuf},
    ptr::{null_mut, NonNull},
};

use windows_sys::Win32::{
    Foundation::{LocalFree, ERROR_ALREADY_EXISTS},
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
            GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
        },
        EqualSid, GetAce, GetSecurityDescriptorControl, GetTokenInformation, IsWellKnownSid,
        TokenUser, WinBuiltinAdministratorsSid, ACCESS_ALLOWED_ACE, ACE_HEADER,
        CONTAINER_INHERIT_ACE, DACL_SECURITY_INFORMATION, INHERIT_ONLY_ACE,
        NO_PROPAGATE_INHERIT_ACE, OBJECT_INHERIT_ACE, OWNER_SECURITY_INFORMATION, PSID,
        SECURITY_ATTRIBUTES, SECURITY_MAX_SID_SIZE, SE_DACL_PROTECTED, TOKEN_QUERY, TOKEN_USER,
    },
    Storage::FileSystem::{
        CreateDirectoryW, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
        READ_CONTROL,
    },
    System::{
        SystemServices::ACCESS_ALLOWED_ACE_TYPE,
        Threading::{GetCurrentProcess, OpenProcessToken},
    },
};

struct LocalAllocation(NonNull<c_void>);

impl LocalAllocation {
    fn new(pointer: *mut c_void) -> Self {
        Self(NonNull::new(pointer).expect("Win32 returned an allocation"))
    }
}

impl Drop for LocalAllocation {
    fn drop(&mut self) {
        // SAFETY: The Win32 calls returning these allocations require LocalFree.
        unsafe { LocalFree(self.0.as_ptr()) };
    }
}

fn wide(value: &OsStr) -> Vec<u16> {
    value.encode_wide().chain([0]).collect()
}

fn with_user_sid<T>(use_sid: impl FnOnce(PSID) -> T) -> io::Result<T> {
    #[repr(C)]
    struct TokenUserBuffer {
        user: TOKEN_USER,
        sid: [u8; SECURITY_MAX_SID_SIZE as usize],
    }

    let mut token = null_mut();
    // SAFETY: All output pointers in this function refer to live buffers.
    unsafe {
        if OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = OwnedHandle::from_raw_handle(token);
        let mut buffer = std::mem::MaybeUninit::<TokenUserBuffer>::uninit();
        let mut length = 0;
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buffer.as_mut_ptr().cast(),
            std::mem::size_of::<TokenUserBuffer>() as u32,
            &mut length,
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        // The SID points into the buffer. Keep it in place for the callback.
        Ok(use_sid((*buffer.as_ptr()).user.User.Sid))
    }
}

fn string_sid(sid: PSID) -> io::Result<String> {
    let mut value = null_mut();
    // SAFETY: The caller supplies a live SID. Win32 returns a NUL-terminated
    // UTF-16 string and transfers its allocation to the caller.
    unsafe {
        if ConvertSidToStringSidW(sid, &mut value) == 0 {
            return Err(io::Error::last_os_error());
        }
        let _allocation = LocalAllocation::new(value.cast());
        let length = (0..).take_while(|&i| *value.add(i) != 0).count();
        Ok(String::from_utf16_lossy(std::slice::from_raw_parts(
            value, length,
        )))
    }
}

fn create_directory(path: &Path, sddl: &str) -> io::Result<()> {
    let sddl = wide(OsStr::new(sddl));
    let path = wide(path.as_os_str());
    if path[..path.len() - 1].contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "NUL in storage path",
        ));
    }
    let mut descriptor = null_mut();
    // SAFETY: The strings are NUL-terminated. Keep the returned descriptor
    // allocated throughout CreateDirectoryW.
    unsafe {
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        ) == 0
        {
            return Err(io::Error::last_os_error());
        }
        let _allocation = LocalAllocation::new(descriptor);
        let security = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        if CreateDirectoryW(path.as_ptr(), &security) == 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

pub(crate) fn open_directory(path: &Path) -> super::Result<(PathBuf, File)> {
    let path = std::path::absolute(path).map_err(super::io_error)?;
    let path = match path.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
                return Err(super::io_error(error));
            };
            std::fs::create_dir_all(parent).map_err(super::io_error)?;
            let path = parent.canonicalize().map_err(super::io_error)?.join(name);
            let created = with_user_sid(|sid| {
                let sid = string_sid(sid)?;
                create_directory(&path, &format!("O:{sid}D:P(A;OICI;FA;;;{sid})"))
            })
            .flatten();
            if let Err(error) = created {
                if error.raw_os_error() != Some(ERROR_ALREADY_EXISTS as i32) {
                    return Err(super::io_error(error));
                }
            }
            path
        }
        Err(error) => return Err(super::io_error(error)),
    };
    let directory = with_user_sid(|sid| check_path(&path, true, true, sid))
        .map_err(|error| storage_check_error(&path, error))??;
    Ok((path, directory))
}

pub(crate) fn require_private_file(path: &Path) -> super::Result<()> {
    with_user_sid(|sid| check_path(path, false, false, sid).map(drop))
        .map_err(|error| storage_check_error(path, error))?
}

pub(super) fn require_private_contents(root: &Path) -> super::Result<()> {
    with_user_sid(|sid| {
        let mut directories = vec![root.to_owned()];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(directory).map_err(super::io_error)? {
                let entry = entry.map_err(super::io_error)?;
                let path = entry.path();
                let is_directory = entry.file_type().map_err(super::io_error)?.is_dir();
                check_path(&path, is_directory, false, sid)?;
                if is_directory {
                    directories.push(path);
                }
            }
        }
        Ok(())
    })
    .map_err(|error| storage_check_error(root, error))?
}

fn insecure_storage(path: &Path) -> crate::persistence::dto::EngineFailure {
    super::failure(
        "PERMISSION",
        "data",
        &format!("Standalone storage {path:?} requires a private Windows DACL granting access only to the current user. See the Windows storage migration in HOST.md"),
    )
}

fn storage_check_error(path: &Path, error: io::Error) -> crate::persistence::dto::EngineFailure {
    if error.kind() == io::ErrorKind::PermissionDenied {
        insecure_storage(path)
    } else {
        super::io_error(error)
    }
}

fn check_path(path: &Path, directory: bool, root: bool, sid: PSID) -> super::Result<File> {
    let mut options = OpenOptions::new();
    options
        .access_mode(READ_CONTROL | FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_BACKUP_SEMANTICS);
    if root {
        // Keep the checked data directory open without sharing delete access.
        options.share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
    }
    let check_error = |error| storage_check_error(path, error);
    let file = options.open(path).map_err(check_error)?;
    let metadata = file.metadata().map_err(super::io_error)?;
    if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || metadata.is_dir() != directory
        || !private_acl(&file, sid, directory, root).map_err(check_error)?
    {
        return Err(insecure_storage(path));
    }
    Ok(file)
}

fn private_acl(file: &File, user: PSID, directory: bool, root: bool) -> io::Result<bool> {
    let mut descriptor = null_mut();
    let mut owner = null_mut();
    let mut acl = null_mut();
    // SAFETY: GetSecurityInfo returns the owner and DACL in the allocated
    // descriptor. GetAce returns entries within that DACL.
    unsafe {
        let status = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut acl,
            null_mut(),
            &mut descriptor,
        );
        if status != 0 {
            return Err(io::Error::from_raw_os_error(status as i32));
        }
        let _allocation = LocalAllocation::new(descriptor);
        if acl.is_null() || owner.is_null() {
            return Ok(false);
        }
        // Windows can assign Administrators as the default owner of objects
        // created by an elevated token. The DACL still grants only the user.
        if EqualSid(owner, user) == 0
            && (root || IsWellKnownSid(owner, WinBuiltinAdministratorsSid) == 0)
        {
            return Ok(false);
        }
        if root {
            let mut control = 0;
            let mut revision = 0;
            if GetSecurityDescriptorControl(descriptor, &mut control, &mut revision) == 0 {
                return Err(io::Error::last_os_error());
            }
            if control & SE_DACL_PROTECTED == 0 {
                return Ok(false);
            }
        }

        let mut inheritable = false;
        for index in 0..u32::from((*acl).AceCount) {
            let mut entry = null_mut();
            if GetAce(acl, index, &mut entry) == 0 {
                return Err(io::Error::last_os_error());
            }
            if u32::from((*entry.cast::<ACE_HEADER>()).AceType) != ACCESS_ALLOWED_ACE_TYPE {
                return Ok(false);
            }
            let allow = entry.cast::<ACCESS_ALLOWED_ACE>();
            let sid = std::ptr::addr_of_mut!((*allow).SidStart).cast();
            if EqualSid(sid, user) == 0 {
                return Ok(false);
            }
            let flags = u32::from((*allow).Header.AceFlags);
            let inheritance = OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE;
            inheritable |=
                flags & (inheritance | INHERIT_ONLY_ACE | NO_PROPAGATE_INHERIT_ACE) == inheritance;
        }
        Ok(!directory || inheritable)
    }
}

#[cfg(test)]
pub(super) fn create_shared_parent(path: &Path) -> io::Result<()> {
    with_user_sid(|sid| {
        let sid = string_sid(sid)?;
        create_directory(path, &format!("D:P(A;OICI;FA;;;{sid})(A;OICI;GRGX;;;WD)"))
    })
    .flatten()
}

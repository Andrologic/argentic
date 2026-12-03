use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};

use ring::{hmac, rand};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::persistence::{dto::EngineFailure, failure, Result};

const KEY_FILE: &str = "argentic-checkpoint.key";
const KEY_BYTES: usize = 32;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(in super::super) enum ProviderBinding {
    Anonymous,
    Credential([u8; KEY_BYTES]),
}

pub(in super::super) struct ProviderCredential<'a> {
    pub root: &'a Path,
    pub value: Option<&'a str>,
}

impl ProviderCredential<'_> {
    // This digest is only used for live, in-memory history. Durable history
    // stores a MAC issued with the separate host key instead.
    pub fn live_digest(&self) -> Option<[u8; 32]> {
        self.value.map(|value| Sha256::digest(value).into())
    }

    pub(super) fn bind(&self, system: &str, activation: &str) -> Result<ProviderBinding> {
        let Some(value) = self.value else {
            return Ok(ProviderBinding::Anonymous);
        };
        let key = load_key(self.root, true)?;
        let mac = hmac::sign(&key, &binding_input(system, activation, value));
        Ok(ProviderBinding::Credential(
            mac.as_ref().try_into().expect("SHA-256 MAC size"),
        ))
    }

    pub(super) fn verify(
        &self,
        system: &str,
        activation: &str,
        binding: &ProviderBinding,
    ) -> Result<()> {
        match (self.value, binding) {
            (None, ProviderBinding::Anonymous) => Ok(()),
            (Some(value), ProviderBinding::Credential(mac)) => hmac::verify(
                &load_key(self.root, false)?,
                &binding_input(system, activation, value),
                mac,
            )
            .map_err(|_| changed()),
            _ => Err(changed()),
        }
    }
}

fn binding_input(system: &str, activation: &str, credential: &str) -> Vec<u8> {
    [
        b"argentic-checkpoint-credential-v1\0".as_slice(),
        system.as_bytes(),
        b"\0",
        activation.as_bytes(),
        b"\0",
        credential.as_bytes(),
    ]
    .concat()
}

pub(super) fn changed() -> EngineFailure {
    failure(
        "ARGENTIC_SESSION_PROVIDER_CHANGED",
        "work",
        "The Argentic session was recorded with a different provider credential",
    )
}

fn key_unavailable() -> EngineFailure {
    failure(
        "ARGENTIC_SESSION_KEY_UNAVAILABLE",
        "data",
        "The private Argentic checkpoint key is unavailable",
    )
}

fn open_key(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options.read(true).open(path)
}

fn create_key(root: &Path, path: &Path) -> Result<()> {
    let bytes = rand::generate::<[u8; KEY_BYTES]>(&rand::SystemRandom::new())
        .map_err(|_| key_unavailable())?
        .expose();
    let mut staging = tempfile::NamedTempFile::new_in(root).map_err(|_| key_unavailable())?;
    staging
        .write_all(&bytes)
        .and_then(|()| staging.as_file().sync_all())
        .map_err(|_| key_unavailable())?;
    match staging.persist_noclobber(path) {
        Ok(_) => (),
        Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => (),
        Err(_) => return Err(key_unavailable()),
    }
    #[cfg(unix)]
    File::open(root)
        .and_then(|directory| directory.sync_all())
        .map_err(|_| key_unavailable())?;
    Ok(())
}

fn load_key(root: &Path, create: bool) -> Result<hmac::Key> {
    let path = root.join(KEY_FILE);
    let mut file = match open_key(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound && create => {
            create_key(root, &path)?;
            open_key(&path).map_err(|_| key_unavailable())?
        }
        Err(_) => return Err(key_unavailable()),
    };
    let metadata = file.metadata().map_err(|_| key_unavailable())?;
    if !metadata.is_file() || metadata.len() != KEY_BYTES as u64 {
        return Err(key_unavailable());
    }
    #[cfg(unix)]
    crate::sqlite::require_private(&path, &metadata, 0o600)?;
    #[cfg(windows)]
    crate::standalone::windows_storage::require_private_file(&path)?;
    let mut bytes = [0; KEY_BYTES];
    file.read_exact(&mut bytes).map_err(|_| key_unavailable())?;
    Ok(hmac::Key::new(hmac::HMAC_SHA256, &bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_binding_requires_its_original_key_and_checkpoint() {
        let temp = tempfile::tempdir().unwrap();
        #[cfg(windows)]
        let (root, _directory) =
            crate::standalone::windows_storage::open_directory(&temp.path().join("data")).unwrap();
        #[cfg(windows)]
        let root = root.as_path();
        #[cfg(not(windows))]
        let root = temp.path();
        let provider = ProviderCredential {
            root,
            value: Some("fixture"),
        };
        let binding = provider.bind("run", "activation").unwrap();
        provider.verify("run", "activation", &binding).unwrap();
        assert_eq!(
            provider
                .verify("run", "different", &binding)
                .unwrap_err()
                .code,
            "ARGENTIC_SESSION_PROVIDER_CHANGED"
        );
        let path = root.join(KEY_FILE);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            provider
                .verify("run", "activation", &binding)
                .unwrap_err()
                .code,
            "ARGENTIC_SESSION_KEY_UNAVAILABLE"
        );
        assert!(!path.exists());
    }
}

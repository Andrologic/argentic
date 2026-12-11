use std::{
    io::{self, Read},
    os::fd::{AsRawFd, RawFd},
};

const OUTPUT_LIMIT: usize = 256 * 1024;

pub(super) fn nonblocking(fd: RawFd) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags == -1 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[derive(Default)]
pub(super) struct Capture {
    bytes: Vec<u8>,
    pub(super) truncated: bool,
}

impl Capture {
    pub(super) fn pump(&mut self, stream: &mut impl Read) -> io::Result<()> {
        // Yield to the cancellation and deadline checks even when a child
        // continuously fills a pipe.
        for _ in 0..8 {
            match self.read_chunk(stream) {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Require EOF after the confined tree exits. A concurrent host fork can
    /// still hold a close-on-exec copy of the writer until its exec.
    pub(super) fn finish(
        &mut self,
        stream: &mut (impl Read + AsRawFd),
        mut interrupted: impl FnMut() -> bool,
    ) -> io::Result<()> {
        loop {
            let blocked = match self.read_chunk(stream) {
                Ok(true) => continue,
                Ok(false) => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => error,
                Err(error) => return Err(error),
            };
            tracing::debug!("Completion check waiting for pipe EOF after process exit");
            let mut pipe = libc::pollfd {
                fd: stream.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // Wait for data or hangup, checking Stop and the original command
            // deadline at the shell's usual 5 ms cadence.
            loop {
                if interrupted() {
                    return Err(blocked);
                }
                // SAFETY: pipe is one initialized pollfd and stream owns its fd.
                match unsafe { libc::poll(&mut pipe, 1, 5) } {
                    0 => continue,
                    -1 => {
                        let error = io::Error::last_os_error();
                        if error.kind() != io::ErrorKind::Interrupted {
                            return Err(error);
                        }
                    }
                    _ => break,
                }
            }
        }
    }

    fn read_chunk(&mut self, stream: &mut impl Read) -> io::Result<bool> {
        let mut buf = [0; 8192];
        let count = loop {
            match stream.read(&mut buf) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => break result?,
            }
        };
        let available = (OUTPUT_LIMIT - self.bytes.len()).min(count);
        self.bytes.extend_from_slice(&buf[..available]);
        self.truncated |= available < count;
        Ok(count != 0)
    }
    pub(super) fn into_text(self) -> String {
        let mut text = String::from_utf8_lossy(&self.bytes).into_owned();
        if self.truncated {
            text.push_str("\n[Shell output capture limit reached]");
        }
        text
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn completion_check_drains_through_a_delayed_pipe_close() {
        let (mut reader, mut writer) = io::pipe().unwrap();
        nonblocking(reader.as_raw_fd()).unwrap();
        writer.write_all(b"first").unwrap();
        let mut held = Some(writer);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
        let mut capture = Capture::default();
        capture
            .finish(&mut reader, || {
                // Release the last writer only once the reader hits WouldBlock.
                // A trailing byte distinguishes draining to EOF from ignoring it.
                if let Some(mut writer) = held.take() {
                    writer.write_all(b"!").unwrap();
                }
                std::time::Instant::now() >= deadline
            })
            .unwrap();
        assert_eq!(capture.into_text(), "first!");
    }

    #[test]
    fn completion_check_does_not_accept_an_open_pipe_on_interruption() {
        let (mut reader, _writer) = io::pipe().unwrap();
        nonblocking(reader.as_raw_fd()).unwrap();
        let mut checks = 0;
        let error = Capture::default()
            .finish(&mut reader, || {
                checks += 1;
                checks > 1
            })
            .unwrap_err();
        assert_eq!(checks, 2);
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    }
}

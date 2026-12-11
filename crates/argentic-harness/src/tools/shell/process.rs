use std::{
    io::{self, Read},
    os::fd::RawFd,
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

    /// The confined process tree has exited. Its pipes must now reach EOF.
    pub(super) fn finish(&mut self, stream: &mut impl Read) -> io::Result<()> {
        while self.read_chunk(stream)? {}
        Ok(())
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

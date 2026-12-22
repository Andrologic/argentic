use std::{
    io::{self, Read},
    os::fd::{AsRawFd, RawFd},
};

const OUTPUT_LIMIT: usize = 256 * 1024;
const HALF: usize = OUTPUT_LIMIT / 2;
const CAPTURE_NOTICE: &str = "\n[Shell output capture limit reached]";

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
    // For ordinary tools the second half becomes a ring once the buffer
    // fills. A completion check and the launcher retain the prefix only.
    tail_cursor: Option<usize>,
    pub(super) truncated: bool,
}

impl Capture {
    pub(super) fn for_command(completion_check: bool) -> Self {
        Self {
            tail_cursor: (!completion_check).then_some(0),
            ..Self::default()
        }
    }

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

    /// Require EOF for every check that could deliver a result. A concurrent
    /// host fork can still hold a close-on-exec writer after the tree exits.
    /// Only a joined, cancelled check without an exit status can discard the
    /// remaining bytes. It cannot publish changes or satisfy a check.
    pub(super) fn finish(
        &mut self,
        stream: &mut (impl Read + AsRawFd),
        cancelled_without_status: bool,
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
                    if cancelled_without_status {
                        self.truncated = true;
                        return Ok(());
                    }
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
        if let Some(cursor) = &mut self.tail_cursor {
            let extra = &buf[available..count];
            if !extra.is_empty() {
                let tail = &mut self.bytes[HALF..];
                let first = extra.len().min(HALF - *cursor);
                tail[*cursor..*cursor + first].copy_from_slice(&extra[..first]);
                tail[..extra.len() - first].copy_from_slice(&extra[first..]);
                *cursor = (*cursor + extra.len()) % HALF;
            }
        }
        Ok(count != 0)
    }
    pub(super) fn into_text(mut self) -> String {
        if let Some(cursor) = self.tail_cursor.filter(|_| self.truncated) {
            let (head, tail) = self.bytes.split_at_mut(HALF);
            tail.rotate_left(cursor);
            return format!(
                "{}{CAPTURE_NOTICE}\n{}",
                String::from_utf8_lossy(head),
                String::from_utf8_lossy(tail)
            );
        }
        let mut text = String::from_utf8_lossy(&self.bytes).into_owned();
        if self.truncated {
            text.push_str(CAPTURE_NOTICE);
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
    fn tool_capture_keeps_the_stream_ends_across_read_and_ring_boundaries() {
        let data = "abcdefghijklmnopqrstuvwxyz".repeat(32_768);
        for size in [
            OUTPUT_LIMIT - 1,
            OUTPUT_LIMIT,
            OUTPUT_LIMIT + 1,
            OUTPUT_LIMIT + HALF,
            673_801,
        ] {
            let data = &data[..size];
            let mut capture = Capture::for_command(false);
            for mut part in data.as_bytes().chunks(12_347) {
                capture.pump(&mut part).unwrap();
                assert!(part.is_empty());
                assert!(capture.bytes.len() <= OUTPUT_LIMIT);
            }
            assert_eq!(capture.truncated, size > OUTPUT_LIMIT);
            let expected = if size > OUTPUT_LIMIT {
                format!(
                    "{}{CAPTURE_NOTICE}\n{}",
                    &data[..HALF],
                    &data[size - HALF..]
                )
            } else {
                data.into()
            };
            assert_eq!(capture.into_text(), expected);
        }
    }

    #[test]
    fn completion_check_drains_through_a_delayed_pipe_close() {
        let (mut reader, mut writer) = io::pipe().unwrap();
        nonblocking(reader.as_raw_fd()).unwrap();
        writer.write_all(b"first").unwrap();
        let mut held = Some(writer);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
        let mut capture = Capture::default();
        capture
            .finish(&mut reader, false, || {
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
            .finish(&mut reader, false, || {
                checks += 1;
                checks > 1
            })
            .unwrap_err();
        assert_eq!(checks, 2);
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
    }

    #[test]
    fn a_cancelled_check_with_a_joined_tree_marks_a_held_pipe_incomplete() {
        let (mut reader, mut held) = io::pipe().unwrap();
        nonblocking(reader.as_raw_fd()).unwrap();
        held.write_all(b"before stop").unwrap();
        let mut capture = Capture::for_command(true);
        capture.finish(&mut reader, true, || true).unwrap();
        assert!(capture.truncated);
        assert_eq!(capture.bytes, b"before stop");
        drop(held);
    }
}

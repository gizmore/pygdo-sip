use std::env;
use std::ffi::OsString;
use std::fs::{self, DirBuilder};
use std::io::{self, BufReader, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::Duration;

const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);
const WORKER_TIMEOUT: Duration = Duration::from_secs(12);

#[cfg(test)]
fn line(reader: &mut impl Read) -> io::Result<String> {
    bounded_line(reader, 96)
}

fn bounded_line(reader: &mut impl Read, max: usize) -> io::Result<String> {
    let mut buffer = Vec::new();
    for _ in 0..max {
        let mut byte = [0];
        reader.read_exact(&mut byte)?;
        match byte[0] {
            b'\n' => return Ok(String::from_utf8(buffer).expect("ASCII")),
            b' '..=b'~' => buffer.push(byte[0]),
            _ => break,
        }
    }
    Err(io::Error::new(io::ErrorKind::InvalidData, "invalid line"))
}

fn valid_request(request: &str) -> bool {
    matches!(request, "STATUS" | "TRANSCRIPT" | "HANGUP" | "STOP" | "CALLID" | "LISTEN" | "INCOMING")
        || request.strip_prefix("TRANSCRIPT ").or_else(|| request.strip_prefix("ACCEPT ")).is_some_and(|id|
            id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        || request.strip_prefix("SPEAK ").and_then(|s| s.split_once(' ')).is_some_and(|(id, hex)| {
            id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()) &&
            (2..=2048).contains(&hex.len()) && hex.len() % 2 == 0 &&
            hex.bytes().all(|b| b.is_ascii_hexdigit())
        })
        || request.strip_prefix("DIAL ").or_else(|| request.strip_prefix("DIALID ")).is_some_and(|number| {
            (7..=32).contains(&number.len()) && number.bytes().all(|b| b.is_ascii_digit())
        })
}

struct Worker {
    child: Child,
    input: ChildStdin,
    replies: Receiver<String>,
}

fn valid_call_reply(request: &str, payload: &str) -> bool {
    let (id, number) = match payload.split_once(' ') {
        Some((id, number)) if request == "INCOMING" => (id, Some(number)),
        Some(_) => return false,
        None => (payload, None),
    };
    id.len() == 32
        && id.bytes().all(|b| b.is_ascii_hexdigit())
        && number.map_or(true, |number| {
            (7..=32).contains(&number.len()) && number.bytes().all(|b| b.is_ascii_digit())
        })
}

impl Worker {
    fn start(program: &OsString, args: &[OsString]) -> io::Result<Self> {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let input = child.stdin.take().expect("piped stdin");
        let mut output = BufReader::new(child.stdout.take().expect("piped stdout"));
        let (send, replies) = mpsc::sync_channel(1);
        thread::spawn(move || {
            while let Ok(reply) = bounded_line(&mut output, 4102) {
                if send.send(reply).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            child,
            input,
            replies,
        })
    }

    fn request(&mut self, request: &str, timeout: Duration) -> Option<String> {
        // One small write per reply; a stuck worker cannot accumulate requests.
        writeln!(self.input, "{request}").ok()?;
        let reply = self.replies.recv_timeout(timeout).ok()?;
        (matches!(
            reply.as_str(),
            "IDLE"
                | "DIALING"
                | "RINGING"
                | "LISTENING"
                | "ANSWERED"
                | "ENDED"
                | "BUSY"
                | "UNAVAILABLE"
                | "FAILED"
                | "OK"
                | "ASR_UNAVAILABLE"
                | "EMPTY"
                | "TURN"
                | "QUEUED"
                | "NO_CALL"
        ) || reply.strip_prefix("CALL ").is_some_and(|payload| valid_call_reply(request, payload))
        || ["TEXT ", "PART ", "TAIL "].iter().any(|prefix| reply.strip_prefix(prefix).is_some_and(|encoded| {
            !encoded.is_empty() && encoded.len() % 2 == 0
                && encoded.bytes().all(|b| b.is_ascii_hexdigit())
        })))
        .then_some(reply)
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct SocketPath(PathBuf);

impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn serve(path: &Path, program: &OsString, args: &[OsString]) -> io::Result<()> {
    let directory = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "socket needs a private directory")
        })?;
    let actual = fs::symlink_metadata(directory)?;
    if !actual.is_dir()
        || actual.mode() & 0o777 != 0o700
        || actual.uid() != fs::metadata("/proc/self")?.uid()
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "socket directory must be owned by this user with mode 0700",
        ));
    }
    let listener = UnixListener::bind(path)?;
    let _socket_path = SocketPath(path.to_path_buf());
    let mut worker: Option<Worker> = None;
    for incoming in listener.incoming() {
        let mut client = incoming?;
        client.set_read_timeout(Some(CLIENT_TIMEOUT))?;
        client.set_write_timeout(Some(CLIENT_TIMEOUT))?;
        let request = match bounded_line(&mut BufReader::new(&mut client), 2112) {
            Ok(request) if valid_request(&request) => request,
            _ => {
                let _ = writeln!(client, "BAD_REQUEST");
                continue;
            }
        };
        if request == "STOP" {
            let reply = worker
                .take()
                .map(|mut running| running.request("STOP", WORKER_TIMEOUT))
                .unwrap_or_else(|| Some("OK".to_owned()));
            let _ = writeln!(client, "{}", reply.as_deref().unwrap_or("WORKER_LOST"));
            break;
        }
        let dialing = request.starts_with("DIAL ") || request.starts_with("DIALID ");
        if worker.is_none() && (dialing || request == "LISTEN") {
            match Worker::start(program, args) {
                Ok(started) => worker = Some(started),
                Err(_) => {
                    let _ = writeln!(client, "WORKER_UNAVAILABLE");
                    continue;
                }
            }
        }
        let response = match worker.as_mut() {
            None if request == "TRANSCRIPT" => "EMPTY".to_owned(),
            None if request.starts_with("TRANSCRIPT ") => "NO_CALL".to_owned(),
            None if matches!(request.as_str(), "CALLID" | "INCOMING")
                || request.starts_with("SPEAK ") || request.starts_with("ACCEPT ") => "NO_CALL".to_owned(),
            None => "IDLE".to_owned(),
            Some(running) => match running.request(&request, WORKER_TIMEOUT) {
                Some(response) => {
                    if response == "UNAVAILABLE"
                        || (response == "ASR_UNAVAILABLE" && dialing)
                    {
                        worker = None;
                    }
                    response
                }
                None => {
                    worker = None;
                    "WORKER_LOST".to_owned()
                }
            },
        };
        let _ = writeln!(client, "{response}");
    }
    Ok(())
}

fn client(path: &Path, request: &str) -> io::Result<()> {
    if !valid_request(request) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid request"));
    }
    let mut stream = UnixStream::connect(path)?;
    stream.set_write_timeout(Some(CLIENT_TIMEOUT))?;
    stream.set_read_timeout(Some(WORKER_TIMEOUT + CLIENT_TIMEOUT * 2))?;
    writeln!(stream, "{request}")?;
    stream.shutdown(Shutdown::Write)?;
    let response = bounded_line(&mut BufReader::new(stream), 4102)?;
    if let Some(encoded) = response.strip_prefix("TEXT ") {
        let decoded: Result<Vec<_>, _> = (0..encoded.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&encoded[index..index + 2], 16))
            .collect();
        let text = decoded
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid transcript"))?;
        println!("{}", text.replace(char::is_control, " "));
    } else {
        println!("{response}");
    }
    Ok(())
}

fn run() -> io::Result<()> {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [cmd, dir] if cmd == "init" => DirBuilder::new().mode(0o700).create(dir),
        [cmd, path, program, rest @ ..] if cmd == "serve" => {
            serve(Path::new(path), program, rest)
        }
        [cmd, path, request] if cmd == "request" => {
            client(Path::new(path), request.to_str().unwrap_or_default())
        }
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: mira-sipd init DIR | serve SOCKET WORKER [ARGS...] | request SOCKET 'STATUS|TRANSCRIPT|DIAL DIGITS|HANGUP|STOP'",
        )),
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("mira-sipd: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commands_are_not_shell_input() {
        assert!(valid_request("DIAL 0000000"));
        for invalid in ["DIAL +12025550123", "DIAL 111; echo hi", "DIAL 123", "status"] {
            assert!(!valid_request(invalid));
        }
    }

    #[test]
    fn frames_require_bounded_ascii_lines() {
        assert_eq!(line(&mut &b"STATUS\n"[..]).unwrap(), "STATUS");
        assert!(line(&mut &b"STATUS\x00\n"[..]).is_err());
        assert!(line(&mut &b"STATUS"[..]).is_err());
        assert!(line(&mut &[b'A'; 96][..]).is_err());
    }

    #[test]
    fn blocked_worker_is_reaped_without_a_reply() {
        let program = OsString::from("sh");
        let args = ["-c", "read command; read another"].map(OsString::from);
        let mut worker = Worker::start(&program, &args).unwrap();
        let pid = worker.child.id();
        assert_eq!(worker.request("STATUS", Duration::from_millis(100)), None);
        drop(worker);
        assert!(!Path::new("/proc").join(pid.to_string()).exists());
    }
}

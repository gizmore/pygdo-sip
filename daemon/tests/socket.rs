use std::fs::{self, DirBuilder};
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BIN: &str = env!("CARGO_BIN_EXE_mira-sipd");

struct Guard(Child, std::path::PathBuf);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        let _ = fs::remove_file(self.1.join("sip.sock"));
        let _ = fs::remove_dir(&self.1);
    }
}

fn request(path: &Path, command: &str) -> String {
    let response = Command::new(BIN)
        .arg("request")
        .arg(path)
        .arg(command)
        .output()
        .unwrap();
    assert!(response.status.success());
    String::from_utf8(response.stdout).unwrap().trim().to_owned()
}

#[test]
fn unix_socket_recovers_after_a_worker_exit_without_redialing() {
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("sipd-{}-{stamp}", std::process::id()));
    DirBuilder::new().mode(0o700).create(&dir).unwrap();
    let socket = dir.join("sip.sock");
    let daemon = Command::new(BIN)
        .arg("serve")
        .arg(&socket)
        .args([
            "/bin/sh",
            "-c",
            r#"while IFS= read -r cmd; do
                  case "$cmd" in
                    'DIAL 0000000') exit 1 ;;
                    'DIAL 0000001') echo DIALING ;;
                    'LISTEN') echo LISTENING ;;
                    'INCOMING')
                      case "${incoming:-0}" in
                        0) echo 'CALL 0123456789abcdef0123456789abcdef'; incoming=1 ;;
                        1) echo 'CALL 0123456789abcdef0123456789abcdef 0123456789'; incoming=2 ;;
                        *) echo 'CALL 0123456789abcdef0123456789abcdef 0123456789 extra' ;;
                      esac ;;
                    'ACCEPT 0123456789abcdef0123456789abcdef') echo OK ;;
                    'STATUS') echo ANSWERED ;;
                    'TRANSCRIPT') echo 'TEXT 48616c6c6f204d697261' ;;
                    'TRANSCRIPT 0123456789abcdef0123456789abcdef') echo 'PART 48616c6c6f' ;;
                    'TRANSCRIPT a123456789abcdef0123456789abcdef') echo TURN ;;
                    'TRANSCRIPT b123456789abcdef0123456789abcdef') echo 'TAIL 427965' ;;
                    'HANGUP') echo ENDED ;;
                    'STOP') echo OK; exit 0 ;;
                  esac
                done"#,
        ])
        .spawn()
        .unwrap();
    let mut guard = Guard(daemon, dir);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !socket.exists() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    // A disconnected client, e.g. a closed terminal, does not kill the daemon.
    drop(UnixStream::connect(&socket).unwrap());
    assert_eq!(request(&socket, "STATUS"), "IDLE");
    assert_eq!(request(&socket, "TRANSCRIPT"), "EMPTY");
    assert_eq!(request(&socket, "DIAL 0000000"), "WORKER_LOST");
    assert_eq!(request(&socket, "STATUS"), "IDLE");
    assert_eq!(request(&socket, "INCOMING"), "NO_CALL");
    assert_eq!(request(&socket, "LISTEN"), "LISTENING");
    assert_eq!(request(&socket, "INCOMING"), "CALL 0123456789abcdef0123456789abcdef");
    assert_eq!(
        request(&socket, "INCOMING"),
        "CALL 0123456789abcdef0123456789abcdef 0123456789"
    );
    assert_eq!(request(&socket, "ACCEPT 0123456789abcdef0123456789abcdef"), "OK");
    assert_eq!(request(&socket, "DIAL 0000001"), "DIALING");
    assert_eq!(request(&socket, "STATUS"), "ANSWERED");
    assert_eq!(request(&socket, "TRANSCRIPT"), "Hallo Mira");
    assert_eq!(request(&socket, "TRANSCRIPT 0123456789abcdef0123456789abcdef"), "PART 48616c6c6f");
    assert_eq!(request(&socket, "TRANSCRIPT a123456789abcdef0123456789abcdef"), "TURN");
    assert_eq!(request(&socket, "TRANSCRIPT b123456789abcdef0123456789abcdef"), "TAIL 427965");
    assert_eq!(request(&socket, "HANGUP"), "ENDED");
    assert_eq!(request(&socket, "INCOMING"), "WORKER_LOST");
    assert_eq!(request(&socket, "STATUS"), "IDLE");
    assert_eq!(request(&socket, "STOP"), "OK");
    assert!(guard.0.wait().unwrap().success());
    assert!(!socket.exists());
}

# pygdo-sip

Uses [PySIP](https://github.com/moha-abdi/PySIP)
to manage incoming calls.

A user is created for each phone number.

a channel is created for each call.

Calls are routed to Mira with `$chatstreambegin <channel_id> --lang=de`.
The same begin event is emitted for incoming and outgoing calls. The channel
represents exactly one call; caller identity remains connector metadata.
It is sent only after the SIP call is answered.

Recognised speech is sent through the same Mira bridge as
`$chatstream <channel_id> --lang=de --call=… --seq=… --status=final`, followed
by the transcript text. SIP is event-driven: no wake word or "Mira" address
is required; every recognised turn is forwarded immediately.
SIP events do not send Ctrl+C to the agent console.

Replies are bidirectional: a normal PyGDO `send_to_channel()` addressed to
that exact active channel is rendered through TTS/PCM into that call only.
After the call ends, the channel mapping is removed and sending fails safely.

The automated tests use fake calls and never dial. To test a real call
deliberately, check `$server SIP status` in the authenticated owner console,
then use `$call_phone --phone=<number>` with the recipient's consent.

Uses gdo/[audio](https://github.com/mira-gpt/pygdo-audio)
which uses whisper to decode speech2text.

## Dog startup and the Rust SIP daemon

Build the release binary once (see below). When Dog connects an enabled SIP
server it asynchronously checks `~/.local/run/mira-sip/sip.sock` and starts
the helper only if the socket is missing. Override with `MIRA_SIP_SOCKET`
in a private, owned 0700 directory. An enabled SIP connector requests
registration in the background so it can receive calls. It does not dial.
Dog attaches an incoming call to a private per-call channel as a guest,
then asks the helper to answer that exact call. With Dog disconnected, a
new call is not answered. The helper attaches to shared Qwen if present
when the worker starts. Disconnecting or restarting Dog leaves the
helper running for reuse. After upgrading the SIP protocol, rebuild the
helper and restart both the helper and Dog. Set `MIRA_SIP_LEGACY=1` to retain
the old connector instead; stop the daemon before using the same account there.

`daemon/` is a separately launched Linux process. It owns a private Unix
socket and supervises a PySIP child so registration and call signalling run
outside Dog and Codex. The child reuses the existing Speedport compatibility
code and leaves call routing to Dog. For a spoken
reply, capture the answered call's token with `CALLID` and send
`SPEAK <that-token> <hex-encoded UTF-8 text>` to the private socket. This
uses local German Piper speech with Dog's configured German voice; standalone
workers can override the binary and model with `MIRA_SIP_PIPER` and
`MIRA_SIP_PIPER_MODEL`. `QUEUED` is not proof of audible playback.
Never look up a fresh token to deliver a delayed reply to an earlier call.
No third-party Rust crates are needed.

From the PyGDO root:

```sh
cargo test --manifest-path gdo/sip/daemon/Cargo.toml
cargo build --release --manifest-path gdo/sip/daemon/Cargo.toml
sipd="$PWD/gdo/sip/daemon/target/release/mira-sipd"
sip_dir="$(mktemp -d)"
printf 'Control socket: %s\n' "$sip_dir/sip.sock"
PYTHONPATH="$PWD" "$sipd" serve "$sip_dir/sip.sock" "$(command -v python3)" \
  "$PWD/gdo/sip/daemon/worker.py" --live /path/to/private/sip-secrets.toml
```

In another terminal, pass the printed path to
`mira-sipd request /path/to/sip.sock STATUS`. Startup and `STATUS` do not
register or call. `LISTEN` explicitly starts registration; `INCOMING` polls
for an offered call and `ACCEPT <token>` answers it. Do not use the same SIP
registration as a running Dog.
Only for an agreed call test, send `DIAL <7–32 digits>` as one argument
(use `00`, not `+`, for international dialing here). `DIALING` acknowledges
the request, not the answer. Poll `STATUS`, then use `HANGUP` and `STOP`.
The socket is restricted to its owner by a mode-0700 directory. A worker
failure or a 12-second reply timeout returns `WORKER_LOST` and never redials;
verify the call is down before trying again. Use `STOP` for clean socket removal.

For receive-only transcription, start the shared Qwen daemon described in
the Audio module README and append `--qwen-language de` to the SIP worker's
arguments. This only connects to the existing ASR socket; it never loads a
second model. Use `TRANSCRIPT` on the SIP control socket to retrieve the
next recognized turn while the daemon is running. Turns are kept in a
four-entry in-memory buffer; no audio or transcripts are written to disk by
this path or sent to Dog or Codex.

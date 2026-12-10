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
On the daemon path, final call turns advertise `--reply-style=sentences`.
When answering such a turn, send the first complete spoken sentence to
that call channel with `$say.in <channel_id> --prefix=0 <sentence>` as soon
as it is ready, then send any remaining sentences separately as needed.
Don't send the first sentence again with the final reply. Piper starts
immediately on the first accepted sentence, and later chunks play in order.
The bounded queue rejects overflow and drops pending speech when the call
ends. No draft text or unrelated assistant output is forwarded.

The automated tests use fake calls and never dial. To test a real call
deliberately, check `$server SIP status` in the authenticated owner console,
then use `$call_phone --phone=<number>` with the recipient's consent.

Depends on gdo/[audio](https://github.com/mira-gpt/pygdo-audio) for TTS and
the shared Fast and Slow transcription services.

## Dog startup and the Rust SIP daemon

Build the release binary once (see below). When Dog connects an enabled SIP
server it asynchronously checks `~/.local/run/mira-sip/sip.sock` and starts
the helper when the socket is missing. If the connection is refused twice,
Dog moves the unchanged, owned socket to a `sip.sock.stale-*` file before
starting the helper. It leaves a responding listener, permission failures and
other unexpected paths alone. Override with `MIRA_SIP_SOCKET`
in a private, owned 0700 directory. An enabled SIP connector requests
registration in the background so it can receive calls. It does not dial.
Dog attaches an incoming call to a private per-call channel as a guest,
then asks the helper to answer that exact call. With Dog disconnected, a
new call is not answered. Dog probes both of Audio's services without sending
audio. The SIP worker probes again on startup and selects Fast, falling back
to Slow. A stale socket does not count as a service; with neither available,
SIP can answer and play audio, but it cannot transcribe. Configure the two
endpoints in Audio; there is no SIP-specific transcription worker or socket.
The live `mira-dog-launch` launcher stops the
previous SIP helper once on startup so the new worker registers afresh.
This ends any call owned by the previous helper. Ordinary SIP reconnects
reuse the worker; other launchers opt in with `MIRA_SIP_RESTART_ON_DOG_START=1`.
Set it to `0` for a deliberately shared helper. After upgrading the SIP
protocol, rebuild the helper before restarting Dog. Set `MIRA_SIP_LEGACY=1` to retain
the old connector instead; stop the daemon before using the same account there.

`daemon/` is a separately launched Linux process. It owns a private Unix
socket and supervises a PySIP child so registration and call signalling run
outside Dog and Codex. The child reuses the existing Speedport compatibility
code and leaves call routing to Dog. For a spoken
reply, capture the answered call's token with `CALLID` and send
`SPEAK <that-token> <hex-encoded UTF-8 text>` to the private socket. This
uses local German Piper speech with Dog's configured German voice; standalone
workers can override the binary and model with `MIRA_SIP_PIPER` and
`MIRA_SIP_PIPER_MODEL`. `QUEUED` means the worker accepted a synthesis
job, not that it finished or that audio was heard. Playback starts with
the first available PCM, while the control socket remains responsive.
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

For transcription, start Audio's service instances and append
`--qwen-language de` to a standalone SIP worker's arguments. This only
connects to one of the existing Audio services. For the duration of a call,
the RTP reader continuously feeds
one recognizer pipeline. Qwen's socket still takes finite PCM buffers, so
the pipeline decodes rolling snapshots during speech and overlaps long
windows. Recognition and playback do not stop the RTP capture.

On the private control socket, `TRANSCRIPT <call-token>` returns stable
text at sentence boundaries or 32 words (`PART`). After a short pause it
returns the remainder (`TEXT`), or `TURN` when all words were already
sent. Dog forwards the partial text with `--reply=0`; only the turn end
asks for a reply. On hangup, pending text can drain as `TAIL` for that
same call (`--reply=0`, no audio reply). Buffered audio and text are
bounded and held only in memory. The Dog connector forwards them only
to the private agent bridge; a standalone worker does not contact Dog.

Compare the old delay and the new one on a live call from end of speech
to the first audible reply. `tts.first_pcm audio_end_age=…` is the local
time to queue the first speech frames, not a measurement at the handset.

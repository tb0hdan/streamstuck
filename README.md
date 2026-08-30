# streamstuck

Watches internet radio streams and reports the ones that have quietly stopped
working — including the cases where the connection is perfectly healthy and the
audio is not.

## Build and run

```sh
make build

# Ad-hoc: watch one stream with defaults, no config file.
./bin/streamstuck -url https://ice1.somafm.com/groovesalad-128-mp3

# Normal operation.
cp config.example.json config.json
./bin/streamstuck -config config.json

# Validate a config without connecting to anything.
./bin/streamstuck -config config.json -check
```

`ffmpeg` must be on `PATH` for the silence detector. If it is missing, that one
detector reports itself unavailable and the rest carry on.

## What gets detected

| Failure | Detector | Notes |
| --- | --- | --- |
| Half-open socket, no bytes, no error | `stall` + idle watchdog | The watchdog forces the reconnect; the detector raises the alert |
| Origin trickling far below its bitrate | `stall` | Floor is `rate_factor × icy-br`, or `min_bytes_per_sec` when the origin does not advertise one |
| Connection refused, 404, TLS failure, origin closing the stream | `connection` | Reported once per outage, not once per retry |
| Dead air at full bitrate | `silence` | Alert is delayed by `min_duration`; that is how long ffmpeg waits before calling a quiet passage silence |

The gap this leaves is a stream delivering a healthy bitrate of *real* audio
that happens to be the same thirty seconds on a loop. See below.

## Configuration

Every field has a default, so a config file only needs to state what it
changes. Durations are Go duration strings (`"30s"`, `"2m"`); a bare number is
read as seconds. Unknown fields are rejected rather than ignored, so a typo in
a section name fails at startup instead of silently disabling a detector.

The two knobs worth thinking about before deploying:

- `stall.stall_after` — how long a slow stream is tolerated. Too low and normal
  origin-side burstiness pages you. It is clamped to be at least `stall.window`.
- `silence.threshold_db` — `-50` catches true digital silence and most dead air.
  Move toward `-60` if an encoder adds noise to the floor, toward `-40` to catch
  a feed that has gone very quiet but not silent.

Per-stream `"detectors": ["stall"]` narrows which detectors run for one stream,
for cases where an origin is known to be a bad fit for decoding.

### Tuning the stall detector against short sessions

The stall detector needs roughly `window + stall_after` seconds to reach a
verdict, and an origin that recycles the connection faster than that will
always be caught by the `connection` detector first. That is not a failure —
the outage is still reported — but the alert says "disconnected: EOF" instead
of naming the stall, which is a worse diagnosis to wake up to.

A burst buffer stretches this further. SHOUTcast and Icecast typically dump
several seconds of audio the instant you connect, and that burst keeps the
windowed rate above the floor until it scrolls out: roughly
`burst_bytes / floor` seconds of cover before the detector can even start its
`stall_after` countdown.

If you are watching an origin with short sessions, shrink both together:

```json
"stall": { "window": "10s", "stall_after": "10s", "warmup": "5s" }
```

The trade is false positives on a healthy origin that delivers in lumpy bursts,
so lower it only for streams that need it, not globally.

## Adding a detector

A detector is anything implementing `detect.Detector`: `Open`, `Write`, `Close`,
plus a stable `Name`. It receives every byte of the stream and emits
`KindStuck` / `KindRecovered` transitions. Deduplication and the per-stream
health view are the monitor's job, not the detector's.

To add loop/repeat detection — the case none of the current detectors cover —
the shape is:

1. `internal/detect/fingerprint.go`: a detector that pipes audio into `fpcalc`
   (chromaprint) in fixed windows, keeps a ring of recent fingerprints, and
   raises `KindStuck` when a new window matches an old one above a similarity
   threshold. `Silence` is the template: same subprocess plumbing, same
   `asyncPipe` for keeping the read loop unblocked.
2. `internal/config`: a `Fingerprint` section plus a `FingerprintConfig()`
   converter, and add `"fingerprint"` to the allowed names in `Validate`.
3. `cmd/streamstuck/main.go`: one more case in `buildFactories`.

Nothing else needs to change.

## Implementation notes

**Shoutcast status lines.** Legacy Shoutcast servers answer with `ICY 200 OK`
rather than an HTTP status line, which Go's client rejects outright as a
malformed HTTP version. `internal/monitor/icy.go` rewrites the first nine bytes
on the way in, so those origins are monitorable at all.

**ICY metadata is not requested.** With `Icy-MetaData: 1` the origin interleaves
metadata blocks into the audio every `icy-metaint` bytes, which would corrupt
everything handed to a decoder unless stripped back out first. Frozen
`StreamTitle` is a weak signal anyway — a station can legitimately play a long
set without changing it.

**Two independent timeouts.** The stall detector decides whether a quiet stream
is worth alerting about; the idle watchdog decides when to give up and
reconnect. They are separate because a half-open socket produces no read error
at all, so without the watchdog the read loop would sit there forever while the
detector correctly alerted about a stream nothing was going to reconnect to.

**Detectors never block the read loop.** Anything feeding a subprocess buffers
through `asyncPipe` and drops chunks rather than waiting. A detector that
stalled the read would fill the socket buffer and get the client dropped for
being slow — manufacturing the outage it exists to detect.

## Tests

```sh
make race
```

The silence tests generate real audio with ffmpeg and run it through the
detector; they skip if ffmpeg is unavailable. The ICY tests serve a Shoutcast
status line from a raw TCP listener.

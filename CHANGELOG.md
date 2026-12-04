# Changelog

## Unreleased

### Added

- `Sentinel.Probe.SDK.Otlp.EpochState.take/1` and `save/3` keep the sealed Sequence Epoch in a
  file across a clean restart, so it needs no `rearm-activation` (EME-532).

### Breaking

- `Receiver.await_decision/3` can return two new errors (#536): `{:error, :closed}` for a
  stopped receiver and `{:error, {:decision_refused, reason}}` for an unspecified action. A
  `Codec.decode_probe_logs/1` refusal of a matched DecideResponse is now
  `{:error, {:decision_refused, request_id, reason}}` instead of a bare reason atom. A caller that
  matches these values exhaustively must add the new shapes; `Gate.decide_from_logs/1` maps both
  to a `:transport` `DecideError`.

### Changed

- A DecideResponse with an unspecified action, once its request id matched, fails every pending
  `Receiver.await_decision/3` for that id at once with `{:error, {:decision_refused, reason}}`,
  and later asks the same way until a valid answer replaces it (#536). The codec returns
  `{:error, {:decision_refused, request_id, reason}}` for it; the HTTP answer is still 400.
- `Receiver.stop/1` fails a pending `await_decision/3` with `{:error, :closed}` instead of
  leaving the caller to exit on a dead server, and an ask after stop is `{:error, :closed}`
  (#536). `Gate.decide_from_logs/1` maps both to a `:transport` `DecideError`, so the gate
  applies its fail mode.

## 0.2.0 - 2026-12-03

Pre-MVP milestone 1.

### Breaking

- The Connect transport is removed (#462). Sentinel serves no `SentinelDecisionService.Decide`
  RPC; the enforcement gate reads each DecideResponse from the OTLP log receiver (ADR-0040).
  - `Sentinel.Probe.SDK.Client.Transport` is deleted, and with it
    `Sentinel.Probe.SDK.Client.Transport.Error`. A decision dependency's failure is now
    `%Sentinel.Probe.SDK.Enforcement.DecideError{kind: :deadline | :cancelled | :transport}`;
    `Gate.decide_from_logs/1` returns a `:deadline` one when no DecideResponse log arrives in
    budget. The `:connect` kind and its `connect-<code>: …` audit reason are gone.
  - `Client.transport_decider/3` is removed.
  - `Client.new/1` builds a detect-only client: it holds Filters, and `decide_func/1` answers
    every request with `{:error, %DecideError{kind: :transport, message: "DecideResponse
    receiver is not configured"}}`, so the gate applies its fail mode. `Client.new/2` with a
    receiver pid or a decide function is unchanged.
  - The `finch` dependency is removed, together with the transitive dependencies only it
    pulled in.

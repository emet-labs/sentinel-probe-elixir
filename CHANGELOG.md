# Changelog

## Unreleased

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

defmodule Sentinel.Probe.SDK.Enforcement.DecideError do
  @moduledoc """
  A decision dependency that produced no `DecideResponse`.

  `kind` is `:deadline` (no `DecideResponse` log arrived before the remaining
  Transport Budget elapsed), `:cancelled` (the host gave up), or `:transport`
  (any other failure, including a client with no decision source).
  `Sentinel.Probe.SDK.Enforcement.Gate.describe_error/1` renders each kind for
  the audit record; every kind routes into the fail mode, never a permit.
  """

  @enforce_keys [:kind, :message]
  defstruct [:kind, :message]

  @type kind :: :deadline | :cancelled | :transport
  @type t :: %__MODULE__{kind: kind(), message: String.t()}
end

defmodule Sentinel.Probe.V1.EventDisposition do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.probe.v1.EventDisposition",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :EVENT_DISPOSITION_UNSPECIFIED, 0
  field :EVENT_DISPOSITION_ACCEPTED, 1
  field :EVENT_DISPOSITION_DUPLICATE, 2
  field :EVENT_DISPOSITION_REFUSED_CONFLICT, 3
  field :EVENT_DISPOSITION_REFUSED_ABOVE_BOUNDARY, 4
  field :EVENT_DISPOSITION_REFUSED_OUT_OF_CONTRACT, 5
  field :EVENT_DISPOSITION_RETRY_LATER, 6
end

defmodule Sentinel.Probe.V1.HaltScopeKind do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.probe.v1.HaltScopeKind",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :HALT_SCOPE_KIND_UNSPECIFIED, 0
  field :HALT_SCOPE_KIND_SOURCE, 1
  field :HALT_SCOPE_KIND_SPECIFICATION, 2
  field :HALT_SCOPE_KIND_ALL, 3
end

defmodule Sentinel.Probe.V1.HaltAckState do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.probe.v1.HaltAckState",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :HALT_ACK_STATE_UNSPECIFIED, 0
  field :HALT_ACK_STATE_IN_FORCE, 1
  field :HALT_ACK_STATE_CANNOT_HALT, 2
  field :HALT_ACK_STATE_ENDED, 3
end

defmodule Sentinel.Probe.V1.NackReason do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.probe.v1.NackReason",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :NACK_REASON_UNSPECIFIED, 0
  field :NACK_REASON_UNAUTHENTICATED, 1
  field :NACK_REASON_UNKNOWN_SOURCE, 2
  field :NACK_REASON_UNSUPPORTED_VERSION, 3
  field :NACK_REASON_PROTOCOL_VIOLATION, 4
  field :NACK_REASON_CREDITS_EXCEEDED, 5
  field :NACK_REASON_UNAVAILABLE, 6
  field :NACK_REASON_REFUSED, 7
end

defmodule Sentinel.Probe.V1.ProbeMessage do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.ProbeMessage",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  oneof :message, 0

  field :hello, 1, type: Sentinel.Probe.V1.Hello, oneof: 0
  field :event_batch, 2, type: Sentinel.Probe.V1.EventBatch, json_name: "eventBatch", oneof: 0

  field :source_status, 3,
    type: Sentinel.Probe.V1.SourceStatus,
    json_name: "sourceStatus",
    oneof: 0

  field :heartbeat, 4, type: Sentinel.Probe.V1.Heartbeat, oneof: 0
  field :halt_ack, 5, type: Sentinel.Probe.V1.HaltAck, json_name: "haltAck", oneof: 0
end

defmodule Sentinel.Probe.V1.ServerMessage do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.ServerMessage",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  oneof :message, 0

  field :welcome, 1, type: Sentinel.Probe.V1.Welcome, oneof: 0
  field :filter_push, 2, type: Sentinel.Probe.V1.FilterPush, json_name: "filterPush", oneof: 0
  field :batch_ack, 3, type: Sentinel.Probe.V1.BatchAck, json_name: "batchAck", oneof: 0
  field :halt, 4, type: Sentinel.Probe.V1.Halt, oneof: 0
  field :resume, 5, type: Sentinel.Probe.V1.Resume, oneof: 0
  field :nack, 6, type: Sentinel.Probe.V1.Nack, oneof: 0
end

defmodule Sentinel.Probe.V1.Hello do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.Hello",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :source_handle, 1, type: :string, json_name: "sourceHandle"
  field :protocol_versions, 2, repeated: true, type: :string, json_name: "protocolVersions"

  field :supported_capabilities, 3,
    repeated: true,
    type: Sentinel.Model.V1.SourceCapability,
    json_name: "supportedCapabilities",
    enum: true

  field :session_nonce, 4, type: :bytes, json_name: "sessionNonce"
  field :credential, 5, type: :string
  field :accepted_compression, 6, repeated: true, type: :string, json_name: "acceptedCompression"
end

defmodule Sentinel.Probe.V1.Welcome do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.Welcome",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :protocol_version, 1, type: :string, json_name: "protocolVersion"
  field :session_nonce, 2, type: :bytes, json_name: "sessionNonce"
  field :session_id, 3, type: :string, json_name: "sessionId"
  field :lease_duration_nanoseconds, 4, type: :uint64, json_name: "leaseDurationNanoseconds"
  field :initial_credits, 5, type: :uint32, json_name: "initialCredits"

  field :effective_tier, 6,
    type: Sentinel.Model.V1.SourceTier,
    json_name: "effectiveTier",
    enum: true

  field :effective_capabilities, 7,
    repeated: true,
    type: Sentinel.Model.V1.SourceCapability,
    json_name: "effectiveCapabilities",
    enum: true
end

defmodule Sentinel.Probe.V1.EventBatch do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.EventBatch",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :batch_id, 1, type: :uint64, json_name: "batchId"
  field :events, 2, repeated: true, type: Sentinel.Model.V1.ProducerEvent
end

defmodule Sentinel.Probe.V1.EventResult do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.EventResult",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :slot, 1, type: Sentinel.Model.V1.SequenceCoordinate
  field :disposition, 2, type: Sentinel.Probe.V1.EventDisposition, enum: true
  field :detail, 3, type: :string
end

defmodule Sentinel.Probe.V1.BatchAck do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.BatchAck",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :batch_id, 1, type: :uint64, json_name: "batchId"
  field :results, 2, repeated: true, type: Sentinel.Probe.V1.EventResult

  field :high_water_marks, 3,
    repeated: true,
    type: Sentinel.Model.V1.SequenceCoordinate,
    json_name: "highWaterMarks"

  field :credits, 4, type: :uint32
end

defmodule Sentinel.Probe.V1.SourceStatus do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.SourceStatus",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :signal, 1, type: Sentinel.Model.V1.ProducerCompletenessSignal
end

defmodule Sentinel.Probe.V1.Heartbeat do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.Heartbeat",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :sent_at, 1, type: Sentinel.Model.V1.OccurrenceTime, json_name: "sentAt"
end

defmodule Sentinel.Probe.V1.FilterPush do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.FilterPush",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :filter, 1, type: Sentinel.Model.V1.EventFilter
end

defmodule Sentinel.Probe.V1.HaltScope do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.HaltScope",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :kind, 1, type: Sentinel.Probe.V1.HaltScopeKind, enum: true
  field :specification_id, 2, type: :string, json_name: "specificationId"
end

defmodule Sentinel.Probe.V1.Halt do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.Halt",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :halt_id, 1, type: :string, json_name: "haltId"
  field :scope, 2, type: Sentinel.Probe.V1.HaltScope
  field :reason, 3, type: :string
  field :duration_nanoseconds, 4, type: :uint64, json_name: "durationNanoseconds"
end

defmodule Sentinel.Probe.V1.Resume do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.Resume",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :halt_id, 1, type: :string, json_name: "haltId"
end

defmodule Sentinel.Probe.V1.HaltAck do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.HaltAck",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :halt_id, 1, type: :string, json_name: "haltId"
  field :state, 2, type: Sentinel.Probe.V1.HaltAckState, enum: true
  field :applied_scope, 3, type: Sentinel.Probe.V1.HaltScope, json_name: "appliedScope"

  field :remaining_duration_nanoseconds, 4,
    type: :uint64,
    json_name: "remainingDurationNanoseconds"
end

defmodule Sentinel.Probe.V1.Nack do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.probe.v1.Nack",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :reason, 1, type: Sentinel.Probe.V1.NackReason, enum: true
  field :batch_id, 2, proto3_optional: true, type: :uint64, json_name: "batchId"
  field :detail, 3, type: :string
end

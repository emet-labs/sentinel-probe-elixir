defmodule Sentinel.Model.V1.EvaluabilityState do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.model.v1.EvaluabilityState",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :EVALUABILITY_STATE_UNSPECIFIED, 0
  field :EVALUABILITY_STATE_NOT_EVALUABLE, 1
  field :EVALUABILITY_STATE_EVALUABLE, 2
end

defmodule Sentinel.Model.V1.NotEvaluableReason do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.model.v1.NotEvaluableReason",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :NOT_EVALUABLE_REASON_UNSPECIFIED, 0
  field :NOT_EVALUABLE_REASON_MISSING_SOURCE_EVIDENCE, 1
  field :NOT_EVALUABLE_REASON_MISSING_LAST_EMITTED, 2
  field :NOT_EVALUABLE_REASON_NO_REQUIRED_SOURCES, 3
  field :NOT_EVALUABLE_REASON_INCOMPLETE_EVIDENCE_COVERAGE, 4
  field :NOT_EVALUABLE_REASON_CORPUS_DATA_CLASS, 5
  field :NOT_EVALUABLE_REASON_NO_REVIEWED_MONITOR, 6
end

defmodule Sentinel.Model.V1.NotEvaluableMissing do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "sentinel.model.v1.NotEvaluableMissing",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :NOT_EVALUABLE_MISSING_UNSPECIFIED, 0
  field :NOT_EVALUABLE_MISSING_SOURCE_EVIDENCE, 1
  field :NOT_EVALUABLE_MISSING_LAST_EMITTED, 2
  field :NOT_EVALUABLE_MISSING_REAPED, 3
  field :NOT_EVALUABLE_MISSING_NEVER_RETAINED, 4
  field :NOT_EVALUABLE_MISSING_CORPUS, 5
end

defmodule Sentinel.Model.V1.NotEvaluableSource do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.model.v1.NotEvaluableSource",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :source, 1, type: Sentinel.Model.V1.SourceIdentity
  field :sequence_epoch, 2, proto3_optional: true, type: :uint64, json_name: "sequenceEpoch"
  field :missing, 3, type: Sentinel.Model.V1.NotEvaluableMissing, enum: true
end

defmodule Sentinel.Model.V1.SpecificationEvaluability do
  @moduledoc false

  use Protobuf,
    full_name: "sentinel.model.v1.SpecificationEvaluability",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :specification_id, 1, type: :string, json_name: "specificationId"
  field :specification_version, 2, type: :string, json_name: "specificationVersion"
  field :state, 3, type: Sentinel.Model.V1.EvaluabilityState, enum: true
  field :reason, 4, type: Sentinel.Model.V1.NotEvaluableReason, enum: true
  field :sources, 5, repeated: true, type: Sentinel.Model.V1.NotEvaluableSource
  field :filter_epoch, 6, proto3_optional: true, type: :uint64, json_name: "filterEpoch"
  field :since, 7, type: Sentinel.Model.V1.ObservationTime
end

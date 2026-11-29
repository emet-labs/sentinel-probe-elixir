defmodule Sentinel.Probe.SDK.Otlp.Exporter do
  @moduledoc """
  Sends OTLP/HTTP protobuf to Sentinel.

  Traces go to `/v1/traces` and producer completeness goes to `/v1/logs`,
  both with `Content-Type: application/x-protobuf` and
  `x-sentinel-source-handle`, plus `Authorization: Bearer` when
  `opts[:bearer_token]` is set (see `Sentinel.Probe.SDK.Otlp.Bearer`). This path
  does not call the Decide RPC.
  """

  alias Sentinel.Model.V1.ProducerCompletenessSignal
  alias Sentinel.Probe.SDK.Emission.Span
  alias Sentinel.Probe.SDK.Otlp.{Bearer, Codec, Http}

  @handle "x-sentinel-source-handle"

  @doc """
  Exports ended spans. A missing predecessor id fails the export.

  `opts[:resource_attributes]` is a list of `{key, value}` OTLP Resource
  attributes (for example `[{"service.name", "shipping"}]`) sent on the
  request's Resource. `opts[:bearer_token]` is the client credential this Probe
  presents as `Authorization: Bearer` when Sentinel requires API authentication
  (`SENTINEL_API_TOKENS_FILE`, #457); omit it for a loopback Sentinel without a
  token file. It is a binary or a `Sentinel.Probe.SDK.Otlp.Bearer.Secret`
  (#717). A blank or non-`b64token` value raises `ArgumentError`. A non-2xx response is `{:error, {:http_status, status,
  body}}` with the response body (a 429 or 503 that sent a usable `Retry-After`
  is `{:http_status, status, body, %{retry_after_ms: ms}}`); `Sentinel.Probe.SDK.Otlp.Http.format_error/1`
  renders it for logs.
  """
  @spec export_traces(String.t(), String.t(), [Span.t()], keyword()) ::
          {:ok, binary()} | {:error, term()}
  def export_traces(endpoint, source_handle, spans, opts \\ [])
      when is_binary(endpoint) and is_binary(source_handle) and is_list(spans) do
    headers = Bearer.headers!(opts[:bearer_token]) ++ [{@handle, source_handle}]

    with {:ok, body} <- Codec.encode_traces(spans, opts) do
      Http.post(endpoint, "/v1/traces", headers, body)
    end
  end

  @doc """
  Exports one producer completeness signal as an OTLP log.

  `opts[:bearer_token]` is sent as `Authorization: Bearer`, as in
  `export_traces/4`.
  """
  @spec export_completeness(String.t(), String.t(), ProducerCompletenessSignal.t(), keyword()) ::
          {:ok, binary()} | {:error, term()}
  def export_completeness(
        endpoint,
        source_handle,
        %ProducerCompletenessSignal{} = signal,
        opts \\ []
      )
      when is_binary(endpoint) and is_binary(source_handle) do
    headers = Bearer.headers!(opts[:bearer_token]) ++ [{@handle, source_handle}]

    with {:ok, body} <- Codec.encode_completeness(signal, source_handle) do
      Http.post(endpoint, "/v1/logs", headers, body)
    end
  end
end

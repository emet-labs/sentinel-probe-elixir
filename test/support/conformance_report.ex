defmodule Sentinel.Probe.SDK.ConformanceReport do
  @moduledoc false
  # The executed-vector report (#489). With SENTINEL_CONFORMANCE_REPORT_DIR set, a conformance
  # test writes <dir>/elixir/<suite kind>/<part>.json once every case it lists has passed;
  # tools/check-probe-sdk-conformance.py --executed counts the ids. Unset, nothing is written.

  @manifest Path.expand("../../../../testdata/probe-sdk-conformance/manifest-v1.json", __DIR__)

  def write(suite_kind, part, format_version, executed) do
    case System.get_env("SENTINEL_CONFORMANCE_REPORT_DIR") do
      root when root in [nil, ""] ->
        :ok

      root ->
        if not Regex.match?(~r/\A[A-Za-z0-9._-]+\z/, part), do: raise("bad report part #{part}")
        manifest = @manifest |> File.read!() |> Jason.decode!()
        dir = Path.join([root, "elixir", suite_kind])
        File.mkdir_p!(dir)

        body =
          Jason.encode!(%{
            "manifest_version" => manifest["format_version"],
            "format_version" => format_version,
            "executed" => executed
          })

        temporary = Path.join(dir, ".#{part}.#{System.unique_integer([:positive])}.tmp")
        File.write!(temporary, body)
        File.rename!(temporary, Path.join(dir, "#{part}.json"))
    end
  end
end

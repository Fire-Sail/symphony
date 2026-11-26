defmodule SymphonyElixir.TrustedOutcome do
  @moduledoc """
  Host-owned, attempt-bound trusted worker outcome export and untrusted
  builder completion-request reader (FIR-63 / MC-01, MC-02, F05, F08, F23).

  All outcome files are written strictly OUTSIDE the builder-writable workspace
  using atomic temp-file + 0600 + fsync + rename semantics. Builder completion
  requests inside `.firesail/completion_request.json` are treated strictly as
  untrusted requests and NEVER confer publication authority.
  """

  require Logger

  @contract_version "1.0.0"
  @max_completion_request_bytes 16_384

  @valid_terminations MapSet.new([
                        "completed_normal",
                        "authorization_withdrawn",
                        "tracker_issue_missing",
                        "max_turns_reached",
                        "forced_termination",
                        "session_start_failed",
                        "turn_failed",
                        "turn_cancelled",
                        "turn_timeout",
                        "port_exit",
                        "tracker_refresh_failed",
                        "before_run_failed"
                      ])

  @spec valid_terminations() :: MapSet.t(String.t())
  def valid_terminations, do: @valid_terminations

  @spec resolve_host_spec_dir(Path.t() | nil, keyword()) :: {:ok, Path.t()} | :disabled | {:error, term()}
  def resolve_host_spec_dir(workspace, opts \\ []) do
    raw =
      Keyword.get(opts, :host_spec_dir) ||
        System.get_env("FIRESAIL_HOST_SPEC_DIR") ||
        case System.get_env("FIRESAIL_EXECUTION_LEASE_DIR") do
          dir when is_binary(dir) and dir != "" -> Path.join(dir, "specs")
          _ -> nil
        end

    case raw do
      nil ->
        :disabled

      "" ->
        :disabled

      dir when is_binary(dir) ->
        expanded = Path.expand(dir)

        cond do
          String.starts_with?(expanded, "/mnt/") ->
            {:error, {:unsafe_host_spec_dir_drvfs, expanded}}

          symlink?(expanded) ->
            {:error, {:unsafe_host_spec_dir_symlink, expanded}}

          is_binary(workspace) and inside_workspace?(expanded, Path.expand(workspace)) ->
            {:error, {:unsafe_host_spec_dir_inside_workspace, expanded}}

          true ->
            {:ok, expanded}
        end
    end
  end

  @spec resolve_attempt_identity(Path.t() | nil, String.t(), keyword()) :: {String.t(), String.t()}
  def resolve_attempt_identity(host_spec_dir, issue_identifier, opts \\ []) do
    from_active =
      if is_binary(host_spec_dir) do
        read_active_attempt_file(host_spec_dir, issue_identifier)
      else
        nil
      end

    attempt_id =
      Keyword.get(opts, :attempt_id) ||
        (from_active && Map.get(from_active, "attempt_id")) ||
        non_empty_env("FIRESAIL_ATTEMPT_ID") ||
        non_empty_env("FIRESAIL_RUN_ID") ||
        "symphony-#{safe_segment(issue_identifier)}-#{System.os_time(:millisecond)}"

    run_id =
      Keyword.get(opts, :run_id) ||
        (from_active && Map.get(from_active, "run_id")) ||
        non_empty_env("FIRESAIL_RUN_ID") ||
        attempt_id

    {to_string(attempt_id), to_string(run_id)}
  end

  @doc """
  Reads and structurally validates the untrusted builder completion request at
  `<workspace>/.firesail/completion_request.json`.

  Rejects symlinks, path escapes, oversized files, invalid JSON, and mismatched
  issue/attempt identifiers. Never grants publication authority.
  """
  @spec read_untrusted_completion_request(Path.t(), String.t(), String.t()) ::
          {:ready, map()} | :none
  def read_untrusted_completion_request(workspace, issue_identifier, attempt_id)
      when is_binary(workspace) and is_binary(issue_identifier) do
    ws_canon = Path.expand(workspace)
    dot_dir = Path.join(ws_canon, ".firesail")
    req_path = Path.join(dot_dir, "completion_request.json")

    with false <- symlink?(dot_dir),
         false <- symlink?(req_path),
         {:ok, %File.Stat{type: :regular, size: size}} when size > 0 and size <= @max_completion_request_bytes <-
           File.lstat(req_path),
         true <- inside_workspace?(Path.expand(req_path), ws_canon),
         {:ok, raw} <- File.read(req_path),
         {:ok, %{} = decoded} <- Jason.decode(raw),
         "ready_for_host_validation" <- Map.get(decoded, "status"),
         true <- matches_issue?(Map.get(decoded, "issue"), issue_identifier),
         true <- matches_optional_attempt?(Map.get(decoded, "attempt_id"), attempt_id) do
      {:ready, decoded}
    else
      _ -> :none
    end
  end

  def read_untrusted_completion_request(_workspace, _issue_identifier, _attempt_id), do: :none

  @spec write_outcome(Path.t() | nil, Path.t() | nil, map(), keyword()) ::
          {:ok, Path.t()} | :disabled | {:error, term()}
  def write_outcome(host_spec_dir, workspace, payload, opts \\ [])

  def write_outcome(nil, workspace, payload, opts) do
    case resolve_host_spec_dir(workspace, opts) do
      {:ok, dir} -> write_outcome(dir, workspace, payload, opts)
      other -> other
    end
  end

  def write_outcome(host_spec_dir, workspace, payload, _opts)
      when is_binary(host_spec_dir) and is_map(payload) do
    termination = Map.get(payload, "assignment_termination")

    if not MapSet.member?(@valid_terminations, termination) do
      {:error, {:invalid_assignment_termination, termination}}
    else
      with :ok <- ensure_host_spec_dir(host_spec_dir, workspace) do
        issue_id = to_string(Map.get(payload, "issue_identifier") || "unknown")
        attempt_id = safe_segment(to_string(Map.get(payload, "attempt_id") || "unknown"))

        full_payload =
          payload
          |> Map.put("contract_version", @contract_version)
          |> Map.put_new("recorded_at", DateTime.utc_now() |> DateTime.truncate(:second) |> DateTime.to_iso8601())

        attempt_file = Path.join(host_spec_dir, "#{issue_id}.#{attempt_id}.symphony_outcome.json")
        latest_file = Path.join(host_spec_dir, "#{issue_id}.symphony_outcome.latest.json")

        with :ok <- atomic_write_json_0600(attempt_file, full_payload),
             :ok <- atomic_write_json_0600(latest_file, full_payload) do
          {:ok, attempt_file}
        end
      end
    end
  end

  @spec write_after_run_outcome(Path.t() | nil, Path.t() | nil, String.t(), String.t(), String.t(), :ok | {:error, term()}, keyword()) ::
          {:ok, Path.t()} | :disabled | {:error, term()}
  def write_after_run_outcome(host_spec_dir, workspace, issue_identifier, attempt_id, run_id, hook_result, opts \\ [])

  def write_after_run_outcome(nil, workspace, issue_identifier, attempt_id, run_id, hook_result, opts) do
    case resolve_host_spec_dir(workspace, opts) do
      {:ok, dir} -> write_after_run_outcome(dir, workspace, issue_identifier, attempt_id, run_id, hook_result, opts)
      other -> other
    end
  end

  def write_after_run_outcome(host_spec_dir, workspace, issue_identifier, attempt_id, run_id, hook_result, _opts)
      when is_binary(host_spec_dir) do
    {status, exit_code, error_reason} = classify_hook_result(hook_result)

    payload = %{
      "contract_version" => @contract_version,
      "issue_identifier" => issue_identifier,
      "attempt_id" => attempt_id,
      "run_id" => run_id,
      "hook" => "after_run",
      "status" => status,
      "exit_code" => exit_code,
      "error_reason" => error_reason,
      "recorded_at" => DateTime.utc_now() |> DateTime.truncate(:second) |> DateTime.to_iso8601()
    }

    with :ok <- ensure_host_spec_dir(host_spec_dir, workspace) do
      safe_att = safe_segment(attempt_id)
      attempt_file = Path.join(host_spec_dir, "#{issue_identifier}.#{safe_att}.after_run_outcome.json")
      latest_file = Path.join(host_spec_dir, "#{issue_identifier}.after_run_outcome.latest.json")

      with :ok <- atomic_write_json_0600(attempt_file, payload),
           :ok <- atomic_write_json_0600(latest_file, payload) do
        {:ok, attempt_file}
      end
    end
  end

  defp classify_hook_result(:ok), do: {"ok", 0, nil}
  defp classify_hook_result({:error, {:workspace_hook_failed, _hook, status, _output}}) when is_integer(status),
    do: {"failed", status, "after_run_exit_#{status}"}
  defp classify_hook_result({:error, {:workspace_hook_timeout, _hook, timeout_ms}}),
    do: {"timeout", nil, "after_run_timeout_#{timeout_ms}ms"}
  defp classify_hook_result({:error, reason}),
    do: {"failed", nil, inspect(reason)}

  defp read_active_attempt_file(host_spec_dir, issue_identifier) do
    path = Path.join(host_spec_dir, "#{issue_identifier}.active_attempt.json")

    with false <- symlink?(path),
         {:ok, raw} <- File.read(path),
         {:ok, %{} = decoded} <- Jason.decode(raw),
         true <- matches_issue?(Map.get(decoded, "issue"), issue_identifier) do
      decoded
    else
      _ -> nil
    end
  end

  @doc """
  Returns true when an attempt-scoped `publication_receipt.json` already
  records a verified completed publication, preventing duplicate replay.
  """
  @spec publication_completed?(Path.t() | nil, String.t() | nil, String.t() | nil) :: boolean()
  def publication_completed?(host_spec_dir, issue_identifier, attempt_id)
      when is_binary(host_spec_dir) and is_binary(issue_identifier) and is_binary(attempt_id) do
    safe_att = safe_segment(attempt_id)
    receipt_path = Path.join(host_spec_dir, "#{issue_identifier}.#{safe_att}.publication_receipt.json")

    with false <- symlink?(receipt_path),
         {:ok, raw} <- File.read(receipt_path),
         {:ok, %{"status" => "verified"}} <- Jason.decode(raw) do
      true
    else
      _ -> false
    end
  end

  def publication_completed?(_, _, _), do: false

  defp ensure_host_spec_dir(host_spec_dir, workspace) do
    with :ok <- validate_host_dir_safety(host_spec_dir, workspace) do
      if File.dir?(host_spec_dir) do
        :ok
      else
        with :ok <- File.mkdir_p(host_spec_dir) do
          File.chmod(host_spec_dir, 0o700)
        end
      end
    end
  end

  defp validate_host_dir_safety(host_spec_dir, workspace) do
    expanded = Path.expand(host_spec_dir)

    cond do
      String.starts_with?(expanded, "/mnt/") ->
        {:error, {:unsafe_host_spec_dir_drvfs, expanded}}

      symlink?(expanded) ->
        {:error, {:unsafe_host_spec_dir_symlink, expanded}}

      is_binary(workspace) and inside_workspace?(expanded, Path.expand(workspace)) ->
        {:error, {:unsafe_host_spec_dir_inside_workspace, expanded}}

      true ->
        :ok
    end
  end

  defp atomic_write_json_0600(target_path, payload) do
    dir = Path.dirname(target_path)
    tmp_path = Path.join(dir, ".#{Path.basename(target_path)}.tmp.#{System.unique_integer([:positive])}")

    try do
      encoded = Jason.encode!(payload, pretty: true) <> "\n"

      case :file.open(String.to_charlist(tmp_path), [:write, :binary, :exclusive]) do
        {:ok, fd} ->
          try do
            :ok = :file.change_mode(String.to_charlist(tmp_path), 0o600)
            :ok = :file.write(fd, encoded)
            :ok = :file.sync(fd)
          after
            :file.close(fd)
          end

          if symlink?(target_path) do
            File.rm(tmp_path)
            {:error, {:unsafe_target_symlink, target_path}}
          else
            case File.rename(tmp_path, target_path) do
              :ok ->
                sync_dir(dir)

              {:error, reason} ->
                File.rm(tmp_path)
                {:error, reason}
            end
          end

        {:error, reason} ->
          {:error, reason}
      end
    rescue
      err ->
        File.rm(tmp_path)
        {:error, err}
    end
  end

  defp sync_dir(dir) do
    case :file.open(String.to_charlist(dir), [:read, :directory]) do
      {:ok, fd} ->
        try do
          :file.sync(fd)
        after
          :file.close(fd)
        end

      {:error, reason} ->
        {:error, {:dir_sync_open_failed, reason}}
    end
  end

  defp inside_workspace?(path, ws_canon) do
    path == ws_canon or String.starts_with?(path, ws_canon <> "/")
  end

  defp symlink?(path) do
    case File.lstat(path) do
      {:ok, %File.Stat{type: :symlink}} -> true
      _ -> false
    end
  end

  defp matches_issue?(val, expected) when is_binary(val) and is_binary(expected) do
    String.upcase(String.trim(val)) == String.upcase(String.trim(expected))
  end

  defp matches_issue?(_, _), do: false

  defp matches_optional_attempt?(nil, _expected), do: true
  defp matches_optional_attempt?("", _expected), do: true
  defp matches_optional_attempt?(val, expected) when is_binary(val), do: String.trim(val) == expected
  defp matches_optional_attempt?(_, _), do: false

  defp non_empty_env(name) do
    case System.get_env(name) do
      val when is_binary(val) ->
        trimmed = String.trim(val)
        if trimmed == "", do: nil, else: trimmed

      _ ->
        nil
    end
  end

  defp safe_segment(value) do
    String.replace(value, ~r/[^a-zA-Z0-9._-]/, "_")
  end
end

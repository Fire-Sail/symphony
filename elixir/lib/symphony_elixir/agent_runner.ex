defmodule SymphonyElixir.AgentRunner do
  @moduledoc """
  Executes a single tracker work item in its workspace with Codex.
  """

  require Logger
  alias SymphonyElixir.Codex.AppServer
  alias SymphonyElixir.{Config, PromptBuilder, Tracker, TrustedOutcome, Workspace}
  alias SymphonyElixir.Tracker.Issue

  @type worker_host :: String.t() | nil

  @completed_non_active_states MapSet.new([
                                 "human review",
                                 "in review",
                                 "done",
                                 "completed",
                                 "closed"
                               ])

  @doc false
  @spec continue_with_issue_for_test(Issue.t(), ([String.t()] -> term())) ::
          {:continue, Issue.t()} | {:done, Issue.t()} | {:error, term()}
  def continue_with_issue_for_test(%Issue{} = issue, issue_state_fetcher)
      when is_function(issue_state_fetcher, 1) do
    continue_with_issue?(issue, issue_state_fetcher)
  end

  @doc false
  @spec classify_turn_error_for_test(term()) :: String.t()
  def classify_turn_error_for_test(reason), do: classify_turn_error(reason)

  @spec run(map(), pid() | nil, keyword()) :: :ok | no_return()
  def run(issue, codex_update_recipient \\ nil, opts \\ []) do
    # The orchestrator owns host retries so one worker lifetime never hops machines.
    worker_host = selected_worker_host(Keyword.get(opts, :worker_host), Config.settings!().worker.ssh_hosts)

    Logger.info("Starting agent run for #{issue_context(issue)} worker_host=#{worker_host_for_log(worker_host)}")

    case run_on_worker_host(issue, codex_update_recipient, opts, worker_host) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.error("Agent run failed for #{issue_context(issue)}: #{inspect(reason)}")
        raise RuntimeError, "Agent run failed for #{issue_context(issue)}: #{inspect(reason)}"
    end
  end

  defp run_on_worker_host(issue, codex_update_recipient, opts, worker_host) do
    Logger.info("Starting worker attempt for #{issue_context(issue)} worker_host=#{worker_host_for_log(worker_host)}")

    case Workspace.create_for_issue(issue, worker_host) do
      {:ok, workspace} ->
        send_worker_runtime_info(codex_update_recipient, issue, worker_host, workspace)
        max_turns = Keyword.get(opts, :max_turns, Config.settings!().agent.max_turns)
        issue_identifier = issue_identifier_of(issue)

        host_spec_dir =
          case TrustedOutcome.resolve_host_spec_dir(workspace, opts) do
            {:ok, dir} ->
              dir

            :disabled ->
              nil

            {:error, reason} ->
              Logger.error("Refusing unsafe FIRESAIL_HOST_SPEC_DIR for #{issue_context(issue)}: #{inspect(reason)}")
              {:error, reason}
          end

        case host_spec_dir do
          {:error, reason} ->
            {:error, reason}

          resolved_spec_dir ->
            {attempt_id, run_id} =
              TrustedOutcome.resolve_attempt_identity(resolved_spec_dir, issue_identifier, opts)

            base_outcome = %{
              "issue_identifier" => issue_identifier,
              "attempt_id" => attempt_id,
              "run_id" => run_id,
              "session_initialized" => false,
              "session_id" => nil,
              "turns_completed" => 0,
              "max_turns" => max_turns,
              "turn_outcomes" => [],
              "assignment_termination" => "forced_termination",
              "completion_signal_accepted" => false,
              "error_reason" => nil
            }

            {run_result, final_outcome} =
              try do
                case Workspace.run_before_run_hook(workspace, issue, worker_host) do
                  :ok ->
                    # Re-resolve attempt_id/run_id AFTER before_run so active_attempt.json written by pre-agent-guard.sh is adopted
                    {post_attempt_id, post_run_id} =
                      TrustedOutcome.resolve_attempt_identity(resolved_spec_dir, issue_identifier, opts)

                    updated_base =
                      base_outcome
                      |> Map.put("attempt_id", post_attempt_id)
                      |> Map.put("run_id", post_run_id)

                    run_codex_turns(
                      workspace,
                      issue,
                      codex_update_recipient,
                      opts,
                      worker_host,
                      updated_base
                    )

                  {:error, reason} ->
                    outcome =
                      base_outcome
                      |> Map.put("assignment_termination", "before_run_failed")
                      |> Map.put("error_reason", inspect(reason))

                    {{:error, reason}, outcome}
                end
              catch
                kind, reason ->
                  outcome =
                    base_outcome
                    |> Map.put("assignment_termination", "forced_termination")
                    |> Map.put("error_reason", "#{kind}: #{inspect(reason)}")

                  if export_trusted_outcome(resolved_spec_dir, workspace, outcome, opts) == :ok do
                    run_and_record_after_run(resolved_spec_dir, workspace, issue, worker_host, outcome, opts)
                  end

                  :erlang.raise(kind, reason, __STACKTRACE__)
              end

            # Export host-owned trusted worker outcome BEFORE after_run executes (MC-01, F05, F08, C02-SYM-01)
            case export_trusted_outcome(resolved_spec_dir, workspace, final_outcome, opts) do
              :ok ->
                # Run after_run and durably capture hook outcome/failures (F23, C02-SYM-01)
                after_run_res =
                  run_and_record_after_run(resolved_spec_dir, workspace, issue, worker_host, final_outcome, opts)

                case {run_result, after_run_res} do
                  {_, {:error, {:after_run_outcome_persistence_failed, _, _} = persist_err}} ->
                    case run_result do
                      {:error, run_err} -> {:error, {run_err, persist_err}}
                      _ -> {:error, persist_err}
                    end

                  {:ok, {:error, hook_reason}} ->
                    if strict_after_run?(opts) do
                      {:error, {:after_run_failed, hook_reason}}
                    else
                      :ok
                    end

                  {other, _} ->
                    other
                end

              {:error, persist_reason} ->
                Logger.error(
                  "Skipping after_run for #{issue_context(issue)} because mandatory trusted outcome persistence failed: #{inspect(persist_reason)}"
                )

                case run_result do
                  {:error, run_err} -> {:error, {run_err, persist_reason}}
                  _ -> {:error, persist_reason}
                end
            end
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp export_trusted_outcome(nil, _workspace, _outcome, _opts), do: :ok

  defp export_trusted_outcome(host_spec_dir, workspace, outcome, opts) do
    case TrustedOutcome.write_outcome(host_spec_dir, workspace, outcome, opts) do
      {:ok, _path} ->
        :ok

      :disabled ->
        :ok

      {:error, reason} ->
        Logger.error("Failed to persist trusted symphony outcome: #{inspect(reason)}")
        {:error, {:trusted_outcome_persistence_failed, reason}}
    end
  end

  defp run_and_record_after_run(host_spec_dir, workspace, issue, worker_host, outcome, opts) do
    issue_id = Map.get(outcome, "issue_identifier")
    attempt_id = Map.get(outcome, "attempt_id")
    run_id = Map.get(outcome, "run_id")

    hook_result =
      if is_binary(host_spec_dir) and TrustedOutcome.publication_completed?(host_spec_dir, issue_id, attempt_id) do
        Logger.info("Skipping after_run for #{issue_context(issue)} attempt_id=#{attempt_id}: verified publication_receipt already exists")
        :ok
      else
        res = Workspace.run_after_run_hook_detailed(workspace, issue, worker_host)

        case res do
          :ok ->
            :ok

          {:error, reason} ->
            Logger.warning("after_run hook failed for #{issue_context(issue)}: #{inspect(reason)}")
        end

        res
      end

    if is_binary(host_spec_dir) do
      case TrustedOutcome.write_after_run_outcome(
             host_spec_dir,
             workspace,
             issue_id,
             attempt_id,
             run_id,
             hook_result,
             opts
           ) do
        {:ok, _path} ->
          hook_result

        :disabled ->
          hook_result

        {:error, err} ->
          Logger.error("Failed to persist after_run outcome: #{inspect(err)}")
          {:error, {:after_run_outcome_persistence_failed, err, hook_result}}
      end
    else
      hook_result
    end
  end

  defp strict_after_run?(opts) do
    Keyword.get(opts, :strict_after_run, System.get_env("FIRESAIL_STRICT_AFTER_RUN") == "true")
  end

  defp codex_message_handler(recipient, issue) do
    fn message ->
      send_codex_update(recipient, issue, message)
    end
  end

  defp send_codex_update(recipient, %Issue{id: issue_id}, message)
       when is_binary(issue_id) and is_pid(recipient) do
    send(recipient, {:codex_worker_update, issue_id, message})
    :ok
  end

  defp send_codex_update(_recipient, _issue, _message), do: :ok

  defp send_worker_runtime_info(recipient, %Issue{id: issue_id}, worker_host, workspace)
       when is_binary(issue_id) and is_pid(recipient) and is_binary(workspace) do
    send(
      recipient,
      {:worker_runtime_info, issue_id,
       %{
         worker_host: worker_host,
         workspace_path: workspace
       }}
    )

    :ok
  end

  defp send_worker_runtime_info(_recipient, _issue, _worker_host, _workspace), do: :ok

  defp run_codex_turns(workspace, issue, codex_update_recipient, opts, worker_host, base_outcome) do
    max_turns = Map.get(base_outcome, "max_turns")
    issue_state_fetcher = Keyword.get(opts, :issue_state_fetcher, &Tracker.fetch_issues_by_ids/1)
    app_server_mod = Keyword.get(opts, :app_server_module, AppServer)

    case app_server_mod.start_session(workspace, worker_host: worker_host) do
      {:ok, session} ->
        init_outcome =
          base_outcome
          |> Map.put("session_initialized", true)
          |> Map.put("session_id", Map.get(session, :thread_id) || Map.get(session, :session_id))

        try do
          do_run_codex_turns(
            app_server_mod,
            session,
            workspace,
            issue,
            codex_update_recipient,
            opts,
            issue_state_fetcher,
            1,
            max_turns,
            init_outcome
          )
        after
          app_server_mod.stop_session(session)
        end

      {:error, reason} ->
        outcome =
          base_outcome
          |> Map.put("session_initialized", false)
          |> Map.put("assignment_termination", "session_start_failed")
          |> Map.put("error_reason", inspect(reason))

        {{:error, reason}, outcome}
    end
  end

  defp do_run_codex_turns(
         app_server_mod,
         app_session,
         workspace,
         issue,
         codex_update_recipient,
         opts,
         issue_state_fetcher,
         turn_number,
         max_turns,
         outcome_acc
       ) do
    prompt = build_turn_prompt(issue, opts, turn_number, max_turns)

    case app_server_mod.run_turn(
           app_session,
           prompt,
           issue,
           on_message: codex_message_handler(codex_update_recipient, issue)
         ) do
      {:ok, turn_session} ->
        session_id = turn_session[:session_id] || Map.get(outcome_acc, "session_id")
        Logger.info("Completed agent run for #{issue_context(issue)} session_id=#{session_id} workspace=#{workspace} turn=#{turn_number}/#{max_turns}")

        turn_entry = %{
          "turn" => turn_number,
          "status" => "completed",
          "session_id" => session_id,
          "error" => nil
        }

        updated_outcome =
          outcome_acc
          |> Map.put("session_id", session_id)
          |> Map.put("turns_completed", turn_number)
          |> Map.update!("turn_outcomes", fn list -> list ++ [turn_entry] end)

        completion_req =
          TrustedOutcome.read_untrusted_completion_request(
            workspace,
            Map.get(updated_outcome, "issue_identifier"),
            Map.get(updated_outcome, "attempt_id")
          )

        case {completion_req, continue_with_issue_classified?(issue, issue_state_fetcher)} do
          {{:ready, _req}, {:continue, _refreshed_issue}} ->
            Logger.info("Accepted untrusted completion request for #{issue_context(issue)} at turn=#{turn_number}/#{max_turns}; terminating assignment cleanly for host validation")

            final =
              updated_outcome
              |> Map.put("assignment_termination", "completed_normal")
              |> Map.put("completion_signal_accepted", true)

            {:ok, final}

          {{:ready, _req}, {:done_completed, _refreshed_issue}} ->
            final =
              updated_outcome
              |> Map.put("assignment_termination", "completed_normal")
              |> Map.put("completion_signal_accepted", true)

            {:ok, final}

          {_, {:done_withdrawn, _refreshed_issue}} ->
            final =
              updated_outcome
              |> Map.put("assignment_termination", "authorization_withdrawn")
              |> Map.put("completion_signal_accepted", false)

            {:ok, final}

          {_, {:done_missing, _issue}} ->
            final =
              updated_outcome
              |> Map.put("assignment_termination", "tracker_issue_missing")
              |> Map.put("completion_signal_accepted", false)

            {:ok, final}

          {_, {:done_completed, _refreshed_issue}} ->
            final =
              updated_outcome
              |> Map.put("assignment_termination", "completed_normal")
              |> Map.put("completion_signal_accepted", false)

            {:ok, final}

          {:none, {:continue, refreshed_issue}} when turn_number < max_turns ->
            Logger.info("Continuing agent run for #{issue_context(refreshed_issue)} after normal turn completion turn=#{turn_number}/#{max_turns}")

            do_run_codex_turns(
              app_server_mod,
              app_session,
              workspace,
              refreshed_issue,
              codex_update_recipient,
              opts,
              issue_state_fetcher,
              turn_number + 1,
              max_turns,
              updated_outcome
            )

          {:none, {:continue, refreshed_issue}} ->
            Logger.info("Reached agent.max_turns for #{issue_context(refreshed_issue)} with issue still active; returning control to orchestrator")

            final =
              updated_outcome
              |> Map.put("assignment_termination", "max_turns_reached")
              |> Map.put("completion_signal_accepted", false)

            {:ok, final}

          {_, {:error, reason}} ->
            final =
              updated_outcome
              |> Map.put("assignment_termination", "tracker_refresh_failed")
              |> Map.put("completion_signal_accepted", false)
              |> Map.put("error_reason", inspect(reason))

            {{:error, reason}, final}
        end

      {:error, reason} ->
        term_class = classify_turn_error(reason)

        turn_entry = %{
          "turn" => turn_number,
          "status" => term_class,
          "session_id" => Map.get(outcome_acc, "session_id"),
          "error" => inspect(reason)
        }

        final =
          outcome_acc
          |> Map.update!("turn_outcomes", fn list -> list ++ [turn_entry] end)
          |> Map.put("assignment_termination", term_class)
          |> Map.put("completion_signal_accepted", false)
          |> Map.put("error_reason", inspect(reason))

        {{:error, reason}, final}
    end
  end

  defp classify_turn_error({:turn_failed, _}), do: "turn_failed"
  defp classify_turn_error({:turn_cancelled, _}), do: "turn_cancelled"
  defp classify_turn_error(:turn_timeout), do: "turn_timeout"
  defp classify_turn_error(:response_timeout), do: "turn_timeout"
  defp classify_turn_error({:port_exit, _}), do: "port_exit"
  defp classify_turn_error(_other), do: "turn_failed"

  defp build_turn_prompt(issue, opts, 1, _max_turns), do: PromptBuilder.build_prompt(issue, opts)

  defp build_turn_prompt(_issue, _opts, turn_number, max_turns) do
    """
    Continuation guidance:

    - The previous Codex turn completed normally, but the tracker work item is still in an active state.
    - This is continuation turn ##{turn_number} of #{max_turns} for the current agent run.
    - Resume from the current workspace and workpad state instead of restarting from scratch.
    - The original task instructions and prior turn context are already present in this thread, so do not restate them before acting.
    - Focus on the remaining ticket work and do not end the turn while the issue stays active unless you are truly blocked.
    """
  end

  defp continue_with_issue?(%Issue{} = issue, issue_state_fetcher) do
    case continue_with_issue_classified?(issue, issue_state_fetcher) do
      {:continue, refreshed} -> {:continue, refreshed}
      {:done_completed, refreshed} -> {:done, refreshed}
      {:done_withdrawn, refreshed} -> {:done, refreshed}
      {:done_missing, refreshed} -> {:done, refreshed}
      {:error, reason} -> {:error, reason}
    end
  end

  defp continue_with_issue?(issue, _issue_state_fetcher), do: {:done, issue}

  defp continue_with_issue_classified?(%Issue{id: issue_id} = issue, issue_state_fetcher)
       when is_binary(issue_id) do
    case issue_state_fetcher.([issue_id]) do
      {:ok, [%Issue{} = refreshed_issue | _]} ->
        cond do
          active_issue_state?(refreshed_issue.state) and issue_routable?(refreshed_issue) ->
            {:continue, refreshed_issue}

          completed_non_active_state?(refreshed_issue.state) ->
            {:done_completed, refreshed_issue}

          true ->
            {:done_withdrawn, refreshed_issue}
        end

      {:ok, []} ->
        {:done_missing, issue}

      {:error, reason} ->
        {:error, {:issue_state_refresh_failed, reason}}
    end
  end

  defp continue_with_issue_classified?(issue, _issue_state_fetcher), do: {:done_completed, issue}

  defp completed_non_active_state?(state_name) when is_binary(state_name) do
    MapSet.member?(@completed_non_active_states, normalize_issue_state(state_name))
  end

  defp completed_non_active_state?(_), do: false

  defp active_issue_state?(state_name) when is_binary(state_name) do
    normalized_state = normalize_issue_state(state_name)

    Config.settings!().tracker.active_states
    |> Enum.any?(fn active_state -> normalize_issue_state(active_state) == normalized_state end)
  end

  defp active_issue_state?(_state_name), do: false

  defp issue_routable?(%Issue{} = issue) do
    Issue.routable?(issue, Config.settings!().tracker.required_labels)
  end

  defp selected_worker_host(nil, []), do: nil

  defp selected_worker_host(preferred_host, configured_hosts) when is_list(configured_hosts) do
    hosts =
      configured_hosts
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))
      |> Enum.uniq()

    case preferred_host do
      host when is_binary(host) and host != "" -> host
      _ when hosts == [] -> nil
      _ -> List.first(hosts)
    end
  end

  defp worker_host_for_log(nil), do: "local"
  defp worker_host_for_log(worker_host), do: worker_host

  defp normalize_issue_state(state_name) when is_binary(state_name) do
    state_name
    |> String.trim()
    |> String.downcase()
  end

  defp issue_identifier_of(%Issue{identifier: id}) when is_binary(id), do: id
  defp issue_identifier_of(%{identifier: id}) when is_binary(id), do: id
  defp issue_identifier_of(_), do: "unknown"

  defp issue_context(%Issue{id: issue_id, identifier: identifier}) do
    "issue_id=#{issue_id} issue_identifier=#{identifier}"
  end

  defp issue_context(other), do: "issue=#{inspect(other)}"
end

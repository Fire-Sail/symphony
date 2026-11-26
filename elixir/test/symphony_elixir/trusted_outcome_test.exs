defmodule SymphonyElixir.TrustedOutcomeTest do
  use SymphonyElixir.TestSupport

  alias SymphonyElixir.{AgentRunner, TrustedOutcome}
  alias SymphonyElixir.Tracker.Issue

  defmodule FakeAppServer do
    def start_session(workspace, _opts) do
      case Process.get(:fake_start_session) do
        fun when is_function(fun, 1) -> fun.(workspace)
        other when not is_nil(other) -> other
        nil -> {:ok, %{thread_id: "thread-test-1", workspace: workspace}}
      end
    end

    def run_turn(session, _prompt, _issue, _opts) do
      turn = (Process.get(:fake_turn_count) || 0) + 1
      Process.put(:fake_turn_count, turn)

      case Process.get(:fake_run_turn) do
        fun when is_function(fun, 2) -> fun.(session, turn)
        _ -> {:ok, %{session_id: "sess-#{turn}"}}
      end
    end

    def stop_session(_session) do
      Process.put(:fake_stop_session_called, true)
      :ok
    end
  end

  setup do
    tmp = Path.join(System.tmp_dir!(), "symphony-trusted-outcome-#{System.unique_integer([:positive])}")
    ws_root = Path.join(tmp, "workspaces")
    host_spec_dir = Path.join(tmp, "host_specs")
    File.mkdir_p!(ws_root)
    File.mkdir_p!(host_spec_dir)
    File.chmod!(host_spec_dir, 0o700)

    on_exit(fn ->
      Process.delete(:fake_start_session)
      Process.delete(:fake_run_turn)
      Process.delete(:fake_turn_count)
      Process.delete(:fake_stop_session_called)
      File.rm_rf(tmp)
    end)

    {:ok, tmp: tmp, ws_root: ws_root, host_spec_dir: host_spec_dir}
  end

  defp base_issue do
    %Issue{
      id: "iss-64",
      identifier: "FIR-64",
      title: "Trusted Outcome Test",
      description: "Test",
      state: "In Progress",
      dispatchable: true,
      labels: ["codex-ready", "exec:deep"]
    }
  end

  test "non-circular completion protocol terminates cleanly with completed_normal while Linear stays active", %{
    ws_root: ws_root,
    host_spec_dir: host_spec_dir
  } do
    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 4,
      hook_after_run: "test -f #{host_spec_dir}/FIR-64.att-1.symphony_outcome.json"
    )

    Process.put(:fake_run_turn, fn session, 1 ->
      req_dir = Path.join(session.workspace, ".firesail")
      File.mkdir_p!(req_dir)
      File.write!(
        Path.join(req_dir, "completion_request.json"),
        Jason.encode!(%{"status" => "ready_for_host_validation", "issue" => "FIR-64", "attempt_id" => "att-1"})
      )
      {:ok, %{session_id: "sess-1"}}
    end)

    active_fetcher = fn ["iss-64"] -> {:ok, [base_issue()]} end

    assert :ok =
             AgentRunner.run(base_issue(), nil,
               app_server_module: FakeAppServer,
               issue_state_fetcher: active_fetcher,
               host_spec_dir: host_spec_dir,
               attempt_id: "att-1",
               run_id: "run-1",
               max_turns: 4,
               strict_after_run: true
             )

    outcome = Path.join(host_spec_dir, "FIR-64.att-1.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert outcome["session_initialized"] == true
    assert outcome["turns_completed"] == 1
    assert outcome["max_turns"] == 4
    assert outcome["assignment_termination"] == "completed_normal"
    assert outcome["completion_signal_accepted"] == true
    assert outcome["attempt_id"] == "att-1"
    assert outcome["run_id"] == "run-1"

    after_run = Path.join(host_spec_dir, "FIR-64.att-1.after_run_outcome.json") |> File.read!() |> Jason.decode!()
    assert after_run["status"] == "ok"
    assert after_run["exit_code"] == 0
  end

  test "max_turns_reached without completion signal is NOT classified as completed_normal", %{
    ws_root: ws_root,
    host_spec_dir: host_spec_dir
  } do
    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 2
    )

    active_fetcher = fn ["iss-64"] -> {:ok, [base_issue()]} end

    assert :ok =
             AgentRunner.run(base_issue(), nil,
               app_server_module: FakeAppServer,
               issue_state_fetcher: active_fetcher,
               host_spec_dir: host_spec_dir,
               attempt_id: "att-max",
               run_id: "run-max",
               max_turns: 2
             )

    outcome = Path.join(host_spec_dir, "FIR-64.att-max.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert outcome["turns_completed"] == 2
    assert outcome["assignment_termination"] == "max_turns_reached"
    assert outcome["completion_signal_accepted"] == false
  end

  test "authorization_withdrawn overrides untrusted builder completion request", %{
    ws_root: ws_root,
    host_spec_dir: host_spec_dir
  } do
    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 4
    )

    Process.put(:fake_run_turn, fn session, 1 ->
      req_dir = Path.join(session.workspace, ".firesail")
      File.mkdir_p!(req_dir)
      File.write!(
        Path.join(req_dir, "completion_request.json"),
        Jason.encode!(%{"status" => "ready_for_host_validation", "issue" => "FIR-64", "attempt_id" => "att-wd"})
      )
      {:ok, %{session_id: "sess-1"}}
    end)

    withdrawn_issue = %{base_issue() | labels: []}
    withdrawn_fetcher = fn ["iss-64"] -> {:ok, [withdrawn_issue]} end

    assert :ok =
             AgentRunner.run(base_issue(), nil,
               app_server_module: FakeAppServer,
               issue_state_fetcher: withdrawn_fetcher,
               host_spec_dir: host_spec_dir,
               attempt_id: "att-wd",
               run_id: "run-wd",
               max_turns: 4
             )

    outcome = Path.join(host_spec_dir, "FIR-64.att-wd.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert outcome["assignment_termination"] == "authorization_withdrawn"
    assert outcome["completion_signal_accepted"] == false
  end

  test "tracker_issue_missing, session_start_failed, turn failures, and before_run_failed are explicitly classified", %{
    ws_root: ws_root,
    host_spec_dir: host_spec_dir
  } do
    # 1. tracker_issue_missing
    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 2
    )

    assert :ok =
             AgentRunner.run(base_issue(), nil,
               app_server_module: FakeAppServer,
               issue_state_fetcher: fn _ -> {:ok, []} end,
               host_spec_dir: host_spec_dir,
               attempt_id: "att-miss",
               run_id: "run-miss",
               max_turns: 2
             )

    miss = Path.join(host_spec_dir, "FIR-64.att-miss.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert miss["assignment_termination"] == "tracker_issue_missing"

    # 2. session_start_failed
    Process.put(:fake_start_session, {:error, {:port_exit, 1}})

    assert_raise RuntimeError, fn ->
      AgentRunner.run(base_issue(), nil,
        app_server_module: FakeAppServer,
        issue_state_fetcher: fn _ -> {:ok, [base_issue()]} end,
        host_spec_dir: host_spec_dir,
        attempt_id: "att-ss",
        run_id: "run-ss",
        max_turns: 2
      )
    end

    ss = Path.join(host_spec_dir, "FIR-64.att-ss.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert ss["session_initialized"] == false
    assert ss["turns_completed"] == 0
    assert ss["assignment_termination"] == "session_start_failed"

    # 3. turn_cancelled
    Process.delete(:fake_start_session)
    Process.put(:fake_run_turn, fn _session, _turn -> {:error, {:turn_cancelled, %{"reason" => "cancelled"}}} end)

    assert_raise RuntimeError, fn ->
      AgentRunner.run(base_issue(), nil,
        app_server_module: FakeAppServer,
        issue_state_fetcher: fn _ -> {:ok, [base_issue()]} end,
        host_spec_dir: host_spec_dir,
        attempt_id: "att-tc",
        run_id: "run-tc",
        max_turns: 2
      )
    end

    tc = Path.join(host_spec_dir, "FIR-64.att-tc.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert tc["session_initialized"] == true
    assert tc["turns_completed"] == 0
    assert tc["assignment_termination"] == "turn_cancelled"

    # 4. before_run_failed + durable after_run failure capture (F23)
    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      hook_before_run: "exit 7",
      hook_after_run: "exit 9"
    )

    assert_raise RuntimeError, fn ->
      AgentRunner.run(base_issue(), nil,
        app_server_module: FakeAppServer,
        issue_state_fetcher: fn _ -> {:ok, [base_issue()]} end,
        host_spec_dir: host_spec_dir,
        attempt_id: "att-br",
        run_id: "run-br",
        max_turns: 2
      )
    end

    br = Path.join(host_spec_dir, "FIR-64.att-br.symphony_outcome.json") |> File.read!() |> Jason.decode!()
    assert br["session_initialized"] == false
    assert br["assignment_termination"] == "before_run_failed"

    ar = Path.join(host_spec_dir, "FIR-64.att-br.after_run_outcome.json") |> File.read!() |> Jason.decode!()
    assert ar["status"] == "failed"
    assert ar["exit_code"] == 9
  end

  test "untrusted completion_request rejects symlinks, wrong issue, and wrong attempt_id", %{tmp: tmp} do
    ws = Path.join(tmp, "ws-untrusted")
    File.mkdir_p!(Path.join(ws, ".firesail"))
    outside = Path.join(tmp, "outside.json")
    File.write!(outside, Jason.encode!(%{"status" => "ready_for_host_validation", "issue" => "FIR-64"}))
    File.ln_s!(outside, Path.join([ws, ".firesail", "completion_request.json"]))

    assert :none == TrustedOutcome.read_untrusted_completion_request(ws, "FIR-64", "att-1")

    File.rm!(Path.join([ws, ".firesail", "completion_request.json"]))
    File.write!(
      Path.join([ws, ".firesail", "completion_request.json"]),
      Jason.encode!(%{"status" => "ready_for_host_validation", "issue" => "FIR-99", "attempt_id" => "att-1"})
    )
    assert :none == TrustedOutcome.read_untrusted_completion_request(ws, "FIR-64", "att-1")

    File.write!(
      Path.join([ws, ".firesail", "completion_request.json"]),
      Jason.encode!(%{"status" => "ready_for_host_validation", "issue" => "FIR-64", "attempt_id" => "att-other"})
    )
    assert :none == TrustedOutcome.read_untrusted_completion_request(ws, "FIR-64", "att-1")
  end

  test "host_spec_dir inside workspace or on /mnt DrvFS is rejected fail-closed", %{tmp: tmp} do
    ws = Path.join(tmp, "ws-safe")
    File.mkdir_p!(ws)
    assert {:error, {:unsafe_host_spec_dir_inside_workspace, _}} =
             TrustedOutcome.resolve_host_spec_dir(ws, host_spec_dir: Path.join(ws, ".firesail"))
    assert {:error, {:unsafe_host_spec_dir_drvfs, _}} =
             TrustedOutcome.resolve_host_spec_dir(ws, host_spec_dir: "/mnt/c/temp/specs")
  end

  test "C02-SYM-01: mandatory outcome persistence failure propagates, skips after_run, and preserves session cleanup", %{
    tmp: tmp,
    ws_root: ws_root
  } do
    ro_spec_dir = Path.join(tmp, "ro_specs")
    File.mkdir_p!(ro_spec_dir)
    File.chmod!(ro_spec_dir, 0o500)
    on_exit(fn -> File.chmod(ro_spec_dir, 0o700) end)

    after_run_marker = Path.join(tmp, "after_run_must_not_execute")

    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 2,
      hook_after_run: "touch #{after_run_marker}"
    )

    assert_raise RuntimeError, ~r/trusted_outcome_persistence_failed/, fn ->
      AgentRunner.run(base_issue(), nil,
        app_server_module: FakeAppServer,
        issue_state_fetcher: fn _ -> {:ok, [base_issue()]} end,
        host_spec_dir: ro_spec_dir,
        attempt_id: "att-ro",
        run_id: "run-ro",
        max_turns: 1,
        strict_after_run: true
      )
    end

    assert Process.get(:fake_stop_session_called) == true
    refute File.exists?(after_run_marker)
  end

  test "C02-SYM-01: after_run evidence persistence failure propagates without false success even with strict_after_run false", %{
    tmp: tmp,
    ws_root: ws_root,
    host_spec_dir: host_spec_dir
  } do
    # Point after_run_outcome target at a symlink so atomic_write_json_0600 fails closed AFTER after_run succeeds
    outside_target = Path.join(tmp, "outside_after_run.json")
    File.write!(outside_target, "{}")
    symlink_target = Path.join(host_spec_dir, "FIR-64.att-arp.after_run_outcome.json")
    File.ln_s!(outside_target, symlink_target)

    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 2,
      hook_after_run: "true"
    )

    assert_raise RuntimeError, ~r/after_run_outcome_persistence_failed/, fn ->
      AgentRunner.run(base_issue(), nil,
        app_server_module: FakeAppServer,
        issue_state_fetcher: fn _ -> {:ok, [base_issue()]} end,
        host_spec_dir: host_spec_dir,
        attempt_id: "att-arp",
        run_id: "run-arp",
        max_turns: 1,
        strict_after_run: false
      )
    end
  end

  test "C02-SYM-01: completed verified publication_receipt prevents after_run publication replay", %{
    tmp: tmp,
    ws_root: ws_root,
    host_spec_dir: host_spec_dir
  } do
    receipt_path = Path.join(host_spec_dir, "FIR-64.att-done.publication_receipt.json")
    File.write!(receipt_path, Jason.encode!(%{"issue" => "FIR-64", "attempt_id" => "att-done", "status" => "verified"}))
    File.chmod!(receipt_path, 0o600)

    replay_marker = Path.join(tmp, "after_run_replayed")

    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: ws_root,
      tracker_required_labels: ["codex-ready"],
      max_turns: 2,
      hook_after_run: "touch #{replay_marker}"
    )

    assert :ok =
             AgentRunner.run(base_issue(), nil,
               app_server_module: FakeAppServer,
               issue_state_fetcher: fn _ -> {:ok, [base_issue()]} end,
               host_spec_dir: host_spec_dir,
               attempt_id: "att-done",
               run_id: "run-done",
               max_turns: 1,
               strict_after_run: true
             )

    refute File.exists?(replay_marker)
    after_run = Path.join(host_spec_dir, "FIR-64.att-done.after_run_outcome.json") |> File.read!() |> Jason.decode!()
    assert after_run["status"] == "ok"
  end
end

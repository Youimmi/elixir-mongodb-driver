defmodule Mongo.TransactionRetriesTest do
  use CollectionCase

  alias Mongo.Session

  @tag :rs_required
  test "transaction returns an error", %{pid: top} do
    coll = unique_collection()

    :ok = Mongo.create(top, coll)

    {:ok, session} = Session.start_session(top, :write, [])
    assert :ok = Session.start_transaction(session)

    assert {:ok, _} = Mongo.insert_one(top, coll, %{name: "Greta"}, session: session)

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 3, failCommands: ["commitTransaction"]]
    ]

    {:ok, _doc} = Mongo.admin_command(top, cmd)

    {:error, %Mongo.Error{}} = Session.commit_transaction(session)

    assert :ok == Session.abort_transaction(session)
    assert :ok == Session.end_session(top, session)
  end

  @tag :rs_required
  test "transaction retry", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    :ok = Mongo.create(top, coll)

    {:ok, session} = Session.start_session(top, :write, [])
    assert :ok = Session.start_transaction(session)

    assert {:ok, _} = Mongo.insert_one(top, coll, %{name: "Greta"}, session: session)

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 3],
      data: [errorCode: 6, failCommands: ["commitTransaction"], errorLabels: ["UnknownTransactionCommitResult"]]
    ]

    {:ok, _doc} = Mongo.admin_command(top, cmd)
    assert :ok == Session.commit_transaction(session)

    assert :ok == Session.end_session(top, session)

    assert [:commitTransaction, :commitTransaction, :commitTransaction] = EventCatcher.failed_events(catcher) |> Enum.map(fn event -> event.command_name end)
    assert [:commitTransaction, :configureFailPoint, :insert, :create] = get_succeeded_events(catcher) |> Enum.reject(fn event -> event == :more_to_come end)
  end

  @tag :rs_required
  test "transaction, return an error", %{pid: top} do
    coll = unique_collection()

    :ok = Mongo.create(top, coll)

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 3, failCommands: ["commitTransaction"]]
    ]

    {:ok, _doc} = Mongo.admin_command(top, cmd)

    assert {:error, %Mongo.Error{}} =
             Mongo.transaction(top, fn ->
               {:ok, _} = Mongo.insert_one(top, coll, %{name: "Greta"})
               {:ok, _} = Mongo.insert_one(top, coll, %{name: "Waldo"})
               {:ok, _} = Mongo.insert_one(top, coll, %{name: "Tom"})

               {:ok, []}
             end)
  end

  @tag :rs_required
  test "transaction, retry commit", %{pid: top} do
    coll = unique_collection()

    :ok = Mongo.create(top, coll)

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 3],
      data: [errorCode: 6, failCommands: ["commitTransaction"], errorLabels: ["UnknownTransactionCommitResult"]]
    ]

    {:ok, _doc} = Mongo.admin_command(top, cmd)

    assert {:ok, []} =
             Mongo.transaction(top, fn ->
               {:ok, _} = Mongo.insert_one(top, coll, %{name: "Greta"})
               {:ok, _} = Mongo.insert_one(top, coll, %{name: "Waldo"})
               {:ok, _} = Mongo.insert_one(top, coll, %{name: "Tom"})

               {:ok, []}
             end)
  end

  @tag :rs_required
  test "transaction, retry commit timeout", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    :ok = Mongo.create(top, coll)

    cmd = [
      configureFailPoint: "failCommand",
      mode: "alwaysOn",
      data: [errorCode: 6, failCommands: ["commitTransaction"], errorLabels: ["UnknownTransactionCommitResult"]]
    ]

    {:ok, _doc} = Mongo.admin_command(top, cmd)

    assert {:error, %Mongo.Error{code: 6, error_labels: ["UnknownTransactionCommitResult"]}} =
             Mongo.transaction(
               top,
               fn ->
                 {:ok, _} = Mongo.insert_one(top, coll, %{name: "Greta"})

                 {:ok, []}
               end,
               transaction_retry_timeout_s: 2
             )

    Mongo.admin_command(top, configureFailPoint: "failCommand", mode: "off")

    assert [:configureFailPoint, :abortTransaction, :insert, :configureFailPoint, :create] = get_succeeded_events(catcher)
  end

  @tag :rs_required
  test "transaction, retry transaction timeout", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    :ok = Mongo.create(top, coll)

    cmd = [
      configureFailPoint: "failCommand",
      mode: "alwaysOn",
      data: [errorCode: 6, failCommands: ["commitTransaction"], errorLabels: ["TransientTransactionError"]]
    ]

    {:ok, _doc} = Mongo.admin_command(top, cmd)

    assert {:error, %Mongo.Error{code: 6, error_labels: ["TransientTransactionError"]}} =
             Mongo.transaction(
               top,
               fn ->
                 {:ok, _} = Mongo.insert_one(top, coll, %{name: "Greta"})
                 {:ok, []}
               end,
               transaction_retry_timeout_s: 2
             )

    Mongo.admin_command(top, configureFailPoint: "failCommand", mode: "off")

    assert [:configureFailPoint, :abortTransaction, :insert, :configureFailPoint, :create] = get_succeeded_events(catcher) |> Enum.reject(fn event -> event == :more_to_come end)
  end

  ## the function of the transaction calls one of these, and the command of the first call fails
  for {name, command} <- [insert_many: "insert", count_documents: "aggregate"] do
    @tag :rs_required
    test "transaction, retry after an error of #{name}", %{pid: top} do
      coll = unique_collection()

      :ok = Mongo.create(top, coll)

      call = fn ->
        case unquote(name) do
          :insert_many -> Mongo.insert_many(top, coll, [%{name: "Greta"}, %{name: "Waldo"}])
          :count_documents -> Mongo.count_documents(top, coll, %{})
        end
      end

      cmd = [
        configureFailPoint: "failCommand",
        mode: [times: 1],
        data: [errorCode: 112, failCommands: [unquote(command)], errorLabels: ["TransientTransactionError"]]
      ]

      {:ok, _doc} = Mongo.admin_command(top, cmd)
      assert {:error, %Mongo.Error{code: 112, error_labels: ["TransientTransactionError"]}} = call.()

      {:ok, _doc} = Mongo.admin_command(top, cmd)
      {:ok, runs} = Agent.start_link(fn -> 0 end)

      assert {:ok, _} =
               Mongo.transaction(top, fn ->
                 Agent.update(runs, &(&1 + 1))
                 call.()
               end)

      assert Agent.get(runs, & &1) == 2
    end
  end

  defp get_succeeded_events(catcher) do
    catcher
    |> EventCatcher.succeeded_events()
    |> Enum.map(fn event -> event.command_name end)
    |> Enum.reject(fn event -> event == :isMaster || event == :more_to_come || event == :hello end)
  end
end

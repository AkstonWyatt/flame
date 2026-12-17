defmodule FLAME.PoolLimitsTest do
  # `FLAME.Pool.update_limits/3`: `:max` and `:max_concurrency` changed on a
  # running pool. Each placed child holds one checkout on its runner until the
  # test process exits or the child is killed.
  use ExUnit.Case, async: true

  alias FLAME.Pool

  setup config do
    if runner = config[:runner] do
      start_supervised!({Pool, Keyword.merge(runner, name: config.test)})
      {:ok, pool_pid: Process.whereis(config.test)}
    else
      :ok
    end
  end

  def slow_grow_start(_meta), do: Process.sleep(600)

  defp child_spec(test_pid) do
    Task.child_spec(fn ->
      ref = Process.monitor(test_pid)
      receive do: ({:DOWN, ^ref, _, _, _} -> :ok)
    end)
  end

  defp place(config, test_pid \\ self()) do
    {:ok, pid} = FLAME.place_child(config.test, child_spec(test_pid), link: false)
    pid
  end

  # A caller that waits in the pool's queue until it gets a runner.
  defp place_async(config) do
    test_pid = self()
    Task.async(fn -> place(config, test_pid) end)
  end

  defp counts(pool_pid) do
    pool_pid
    |> :sys.get_state()
    |> Map.fetch!(:runners)
    |> Map.values()
    |> Enum.sort_by(& &1.seq)
    |> Enum.map(& &1.count)
  end

  defp waiting(pool_pid), do: FLAME.Queue.size(:sys.get_state(pool_pid).waiting)

  defp wait_for(fun, tries \\ 150) do
    cond do
      fun.() ->
        :ok

      tries == 0 ->
        flunk("condition not met in time")

      true ->
        Process.sleep(20)
        wait_for(fun, tries - 1)
    end
  end

  describe "a raise" do
    @tag runner: [min: 1, max: 1, max_concurrency: 2]
    test "serves callers already waiting", config do
      %{pool_pid: pool_pid} = config
      for _ <- 1..2, do: place(config)
      tasks = for _ <- 1..2, do: place_async(config)
      wait_for(fn -> waiting(pool_pid) == 2 end)

      assert :ok = Pool.update_limits(config.test, max_concurrency: 4)

      assert Enum.all?(Task.await_many(tasks), &is_pid/1)
      assert counts(pool_pid) == [4]
      assert waiting(pool_pid) == 0
    end

    @tag runner: [min: 1, max: 1, max_concurrency: 1]
    test "of :max boots one more runner for callers that still wait", config do
      %{pool_pid: pool_pid} = config
      place(config)
      task = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)

      assert :ok = Pool.update_limits(config.test, max: 2)

      assert is_pid(Task.await(task))
      assert counts(pool_pid) == [1, 1]
    end

    @tag runner: [min: 1, max: 1, max_concurrency: 2, placement: :spread]
    test "on a :spread pool with a partly full runner keeps every runner at the cap", config do
      %{pool_pid: pool_pid} = config
      for _ <- 1..2, do: place(config)
      tasks = for _ <- 1..3, do: place_async(config)
      wait_for(fn -> waiting(pool_pid) == 3 end)

      assert :ok = Pool.update_limits(config.test, max_concurrency: 4)

      wait_for(fn -> waiting(pool_pid) == 1 end)
      assert counts(pool_pid) == [4]
      assert Enum.all?(counts(pool_pid), &(&1 <= 4))
      # the fifth caller is still waiting, and is served once the cap rises again
      assert :ok = Pool.update_limits(config.test, max_concurrency: 5)
      assert Enum.all?(Task.await_many(tasks), &is_pid/1)
      assert counts(pool_pid) == [5]
    end

    @tag runner: [min: 2, max: 2, max_concurrency: 2, placement: :pack]
    test "on a :pack pool fills the fullest runner first", config do
      %{pool_pid: pool_pid} = config
      for _ <- 1..4, do: place(config)
      tasks = for _ <- 1..2, do: place_async(config)
      wait_for(fn -> waiting(pool_pid) == 2 end)

      assert :ok = Pool.update_limits(config.test, max_concurrency: 3)

      assert Enum.all?(Task.await_many(tasks), &is_pid/1)
      assert counts(pool_pid) == [3, 3]
    end
  end

  describe "a lower cap" do
    @tag runner: [min: 1, max: 1, max_concurrency: 4]
    test "keeps a runner's children and takes no more", config do
      %{pool_pid: pool_pid} = config
      children = for _ <- 1..4, do: place(config)

      assert :ok = Pool.update_limits(config.test, max_concurrency: 2)

      assert counts(pool_pid) == [4]
      assert Enum.all?(children, &Process.alive?/1)

      task = place_async(config)
      wait_for(fn -> waiting(pool_pid) == 1 end)
      assert counts(pool_pid) == [4]

      # it takes no more until the runner falls below the new cap
      Enum.each(Enum.take(children, 3), &Process.exit(&1, :kill))
      assert is_pid(Task.await(task))
      assert counts(pool_pid) == [2]
    end

    @tag runner: [
           min: 0,
           max: 3,
           max_concurrency: 1,
           boot_timeout: 5_000,
           on_grow_start: &__MODULE__.slow_grow_start/1
         ]
    test "of :max below the count with a boot in flight keeps the boot", config do
      %{pool_pid: pool_pid} = config
      task = place_async(config)
      wait_for(fn -> map_size(:sys.get_state(pool_pid).pending_runners) == 1 end)

      assert :ok = Pool.update_limits(config.test, max: 1)

      assert is_pid(Task.await(task, 10_000))
      state = :sys.get_state(pool_pid)
      assert state.max == 1
      assert map_size(state.runners) == 1
    end
  end

  describe "bad values" do
    @tag runner: [min: 0, max: 2, max_concurrency: 3]
    test "are refused and leave the state unchanged", %{pool_pid: pool_pid, test: name} do
      before = :sys.get_state(pool_pid)

      for bad <- [
            [max: 0],
            [max: -1],
            [max: 1.5],
            [max: :infinity],
            [max: nil],
            [max_concurrency: 0],
            [max_concurrency: "5"],
            [max_concurrency: :unlimited],
            [min: 1],
            [max: 5, bogus: 1],
            [:max],
            %{max: 3},
            :max
          ] do
        assert {:error, _reason} = Pool.update_limits(name, bad)
      end

      state = :sys.get_state(pool_pid)
      assert state.max == before.max
      assert state.max_concurrency == before.max_concurrency
    end

    @tag runner: [min: 0, max: 2, max_concurrency: 3]
    test "a bad key beside a good one changes nothing", %{pool_pid: pool_pid, test: name} do
      assert {:error, _} = Pool.update_limits(name, max: 7, bogus: 1)
      assert :sys.get_state(pool_pid).max == 2
    end
  end

  describe "valid values" do
    @tag runner: [min: 0, max: 2, max_concurrency: 3]
    test "an omitted key stays as it is", %{pool_pid: pool_pid, test: name} do
      assert :ok = Pool.update_limits(name, max: 6)
      state = :sys.get_state(pool_pid)
      assert {state.max, state.max_concurrency} == {6, 3}

      assert :ok = Pool.update_limits(name, max_concurrency: 9)
      state = :sys.get_state(pool_pid)
      assert {state.max, state.max_concurrency} == {6, 9}

      assert :ok = Pool.update_limits(name, [])
      state = :sys.get_state(pool_pid)
      assert {state.max, state.max_concurrency} == {6, 9}
    end

    @tag runner: [min: 1, max: 1, max_concurrency: 1]
    test "accepts :infinity and serves every waiting caller", config do
      %{pool_pid: pool_pid} = config
      place(config)
      tasks = for _ <- 1..3, do: place_async(config)
      wait_for(fn -> waiting(pool_pid) == 3 end)

      assert :ok = Pool.update_limits(config.test, max_concurrency: :infinity)

      assert Enum.all?(Task.await_many(tasks), &is_pid/1)
      assert counts(pool_pid) == [4]
      assert :sys.get_state(pool_pid).max_concurrency == :infinity
    end
  end

  describe "placement" do
    for placement <- [:pack, :spread] do
      @tag runner: [min: 1, max: 1, max_concurrency: 1, placement: placement]
      test "#{placement}: a raise serves a waiting caller", config do
        %{pool_pid: pool_pid} = config
        place(config)
        task = place_async(config)
        wait_for(fn -> waiting(pool_pid) == 1 end)

        assert :ok = Pool.update_limits(config.test, max_concurrency: 2)

        assert is_pid(Task.await(task))
        assert counts(pool_pid) == [2]
      end
    end
  end
end

defmodule Jido.Harness.Adapters.Claude do
  @moduledoc "Claude Code provider profile using claude-agent-acp."
  @behaviour Jido.Harness.Adapter

  alias Jido.Harness.{AdapterSpec, Adapters.Helpers, Capabilities, Error, SessionRequest}

  @session_keys %{
    strict_mcp_config: "strictMcpConfig",
    setting_sources: "settingSources",
    allow_dangerously_skip_permissions: "allowDangerouslySkipPermissions"
  }
  @session_options Map.keys(@session_keys)

  @impl true
  def spec do
    %AdapterSpec{
      provider: :claude,
      name: "Claude Code",
      executable: "claude",
      docs_url: "https://docs.anthropic.com/en/docs/claude-code",
      capabilities: %Capabilities{
        streaming?: true,
        tool_calls?: true,
        tool_results?: true,
        thinking?: true,
        resume?: true,
        usage?: true,
        native_cancel?: true
      },
      acp_agent:
        Jido.Harness.ACPAgentSpec.adapter(
          "claude-agent-acp",
          "@agentclientprotocol/claude-agent-acp@0.70.0",
          %{
            capabilities: %{
              load_session: true,
              multimodal: true,
              dynamic_model: true,
              dynamic_configuration: true,
              usage: true
            },
            session_options: [:provider_session_id, :mcp_config, :append_system_prompt],
            session_provider_options: @session_options,
            turn_options: [:attachments, :content],
            configuration_options: [:model, :reasoning_effort]
          }
        ),
      normalized_options: [:model, :provider_session_id, :mcp_config, :attachments, :reasoning_effort],
      normalized_values: %{reasoning_effort: [nil, :auto, :low, :medium, :high, :xhigh, :max]},
      install: %{npm: "@anthropic-ai/claude-code"}
    }
  end

  @impl Jido.Harness.Adapter
  def acp_validate_request(%SessionRequest{} = request) do
    options = Helpers.provider_options(request.provider_options, @session_options)

    cond do
      map_size(options) != map_size(request.provider_options) ->
        {:error, Error.validation("duplicate Claude session option", provider: :claude)}

      invalid = Enum.find(options, fn {key, value} -> not valid_option?(key, value) end) ->
        {:error,
         Error.validation("invalid Claude session option", provider: :claude, details: %{key: elem(invalid, 0)})}

      true ->
        :ok
    end
  end

  defp valid_option?(:setting_sources, sources) do
    is_list(sources) and Enum.all?(sources, &(&1 in ["user", "project", "local"]))
  end

  defp valid_option?(_key, value), do: is_boolean(value)

  @impl Jido.Harness.Adapter
  def acp_session_meta(%SessionRequest{} = request) do
    options = Helpers.provider_options(request.provider_options, @session_options)

    meta =
      if map_size(options) == 0 do
        %{}
      else
        options = Map.new(options, fn {key, value} -> {Map.fetch!(@session_keys, key), value} end)
        %{"claudeCode" => %{"options" => options}}
      end

    case request.append_system_prompt do
      nil when map_size(meta) == 0 ->
        nil

      nil ->
        meta

      prompt ->
        Map.put(meta, "systemPrompt", %{"type" => "preset", "preset" => "claude_code", "append" => prompt})
    end
  end

  @impl Jido.Harness.Adapter
  def acp_configuration(changes) do
    case Map.pop(changes, :reasoning_effort) do
      {nil, changes} -> changes
      # Claude's "default" row hands effort back to its own per-model settings.
      {:auto, changes} -> Map.put(changes, :effort, "default")
      {effort, changes} -> Map.put(changes, :effort, effort)
    end
  end

  @impl true
  def status(config),
    do:
      Helpers.status(
        :claude,
        spec().executable,
        ["ANTHROPIC_AUTH_TOKEN", "ANTHROPIC_API_KEY", "CLAUDE_CODE_API_KEY"],
        config,
        capabilities: spec().capabilities
      )

  @impl true
  def install(_config, options), do: Helpers.install_npm(:claude, "@anthropic-ai/claude-code", options)
end

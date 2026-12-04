defmodule PulseStreamWeb do
  @moduledoc false

  def controller do
    quote do
      use Phoenix.Controller, formats: [:html, :json]
      import Plug.Conn
    end
  end

  def live_view do
    quote do
      use Phoenix.LiveView,
        layout: {PulseStreamWeb.Layouts, :app}

      import Phoenix.HTML
    end
  end

  def html do
    quote do
      use Phoenix.Component
      import Phoenix.HTML
      import Phoenix.Controller, only: [get_csrf_token: 0]
    end
  end

  defmacro __using__(which) when is_atom(which) do
    apply(__MODULE__, which, [])
  end
end

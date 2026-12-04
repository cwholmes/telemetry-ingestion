defmodule PulseStreamWeb.Router do
  use Phoenix.Router
  import Phoenix.LiveView.Router

  pipeline :browser do
    plug :accepts, ["html"]
    plug :fetch_session
    plug :fetch_live_flash
    plug :put_root_layout, html: {PulseStreamWeb.Layouts, :root}
    plug :protect_from_forgery
    plug :put_secure_browser_headers
  end

  pipeline :api do
    plug :accepts, ["json", "text"]
  end

  scope "/", PulseStreamWeb do
    pipe_through :browser
    live "/", DashboardLive, :index
  end

  scope "/", PulseStreamWeb do
    get "/healthz", HealthController, :healthz
    get "/readyz", HealthController, :readyz
    get "/metrics", HealthController, :prometheus_metrics
  end

  scope "/api/v1", PulseStreamWeb do
    pipe_through :api
    get "/cluster", HealthController, :cluster_status
    post "/ingest", IngestController, :ingest
  end
end

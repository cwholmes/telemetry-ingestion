defmodule PulseStreamWeb.DashboardLiveTest do
  use ExUnit.Case, async: false

  import Phoenix.ConnTest
  import Phoenix.LiveViewTest

  @endpoint PulseStreamWeb.Endpoint

  test "renders health endpoints and mounts LiveView dashboard" do
    conn = build_conn() |> get("/healthz")
    assert conn.status == 200
    assert Jason.decode!(conn.resp_body)["status"] == "ok"

    conn = build_conn() |> get("/readyz")
    assert conn.status == 200

    {:ok, view, html} = live(build_conn(), "/")
    assert html =~ "PulseStream"
    assert html =~ "BEAM CLUSTER"
    assert html =~ "Columnar Zstd Ratio"

    # Trigger built-in PII sample injection event
    view |> element("button", "Test PII Redaction") |> render_click()
    Process.sleep(150)
    updated = render(view)
    assert updated =~ "REDACTED:EMAIL"
  end
end

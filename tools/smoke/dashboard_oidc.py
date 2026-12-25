"""Test or serve a local dashboard with a disposable OIDC provider and separate accounts."""

import argparse
import json
import os
import re
import secrets
import signal
import subprocess
from contextlib import ExitStack, closing
from html import unescape
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.parse import parse_qs, urljoin, urlsplit
from uuid import uuid4

import httpx

SCOPE = "basins-2c75c47118ca1bb22cf92dbd"
OTHER_SCOPE = "basins-" + "a" * 24
ROLES = {"analyst": ["analysis.read", "simulation.run", "pilot.control"],
         "operator": ["scenario.write", "road_status.report"],
         "reviewer": ["road_status.verify"], "publisher": ["road_status.publish"]}
DEX_IMAGE = "ghcr.io/dexidp/dex:v2.46.1"
WEB_PORT = 18097
DEX_PORT = 15556


def docker(*argv, **kwargs):
    return subprocess.run(["docker", *argv], check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout.strip()


def container(stack, name, *argv):
    docker("run", "--detach", "--name", name, *argv)
    stack.callback(docker, "rm", "-f", name)


def wait_http(url):
    deadline = monotonic() + 30
    while monotonic() < deadline:
        try:
            httpx.get(url, timeout=2).raise_for_status()
            return
        except httpx.HTTPError:
            sleep(0.5)
    raise RuntimeError(f"Service did not become ready at {url}")


def write(path, value, mode=0o600):
    path.write_text(value, encoding="utf-8")
    path.chmod(mode)


def smoke_nginx_config(origin, serve):
    template = (Path(__file__).resolve().parents[2] / "infra/docker/dashboard/default.conf").read_text()
    config = template.replace("listen 8080;", f"listen {WEB_PORT};").replace("dashboard-api:8080", "127.0.0.1:8080")
    if serve:
        # Reach the registered callback host before the browser stores the OIDC state cookie.
        config += (
            f"\nserver {{\n    listen {WEB_PORT};\n    server_name 127.0.0.1;\n"
            f"    return 302 {origin}$request_uri;\n}}\n"
        )
    return config


def neo4j_environment():
    settings = json.loads(docker(
        "compose", "exec", "-T", "dashboard-api", "python", "-c",
        'import json, os; print(json.dumps({key: os.getenv(key) for key in ("DASHBOARD_NEO4J_URI", "NEO4J_PASSWORD")}))',
    ))
    if not all(settings.values()):
        raise RuntimeError("The Compose dashboard-api needs DASHBOARD_NEO4J_URI and NEO4J_PASSWORD.")
    return [f"{key}={value}" for key, value in settings.items()]


def login(origin, issuer, account, password):
    client = httpx.Client(base_url=origin, timeout=120, trust_env=False)
    try:
        redirect = client.get("/api/v1/auth/login", params={"workspace": "analyst" if account == "analyst" else "officer"})
        params = parse_qs(urlsplit(redirect.headers["location"]).query)
        assert params.get("code_challenge_method") == ["S256"] and params.get("state") and params.get("nonce")
        form = client.get(redirect.headers["location"], follow_redirects=True)
        form.raise_for_status()
        action = re.search(r'<form[^>]+action="([^"]+)"', form.text)
        assert action and str(form.url).startswith(issuer + "/")
        callback = client.post(
            urljoin(str(form.url), unescape(action.group(1))),
            data={"login": account + "@floodlake.test", "password": password},
            follow_redirects=True,
        )
        assert callback.status_code == 200, f"Login for {account} returned {callback.status_code}"
        me = client.get("/api/v1/me").json()
        assert me["authenticated"], f"OIDC callback did not create a dashboard session for {account}"
        return client
    except BaseException:
        client.close()
        raise


def export_browser_session(client, origin, path):
    session, = (cookie for cookie in client.cookies.jar if cookie.name == "floodlake_session")
    write(path, json.dumps({
        "cookies": [{
            "name": session.name,
            "value": session.value,
            "domain": urlsplit(origin).hostname,
            "path": session.path,
            "expires": session.expires or -1,
            "httpOnly": True,
            "secure": session.secure,
            "sameSite": "Lax",
        }],
        "origins": [],
    }) + "\n")


def check_roles(stack, origin, issuer, passwords, grants, grants_path):
    guest = stack.enter_context(httpx.Client(base_url=origin, timeout=120))
    assert guest.get("/").is_success
    assert guest.get("/api/v1/me").json()["roles"] == []
    assert guest.get("/api/v1/analysis/raster/frame").status_code == 401
    for account, password in passwords.items():
        client = login(origin, issuer, account, password)
        stack.callback(client.close)
        me = client.get("/api/v1/me").json()
        expect_role = "analyst" if account == "analyst" else "officer"
        assert me["roles"] == [expect_role] and set(ROLES[account]) <= set(me["permissions"])
        reports = "/api/v1/operations/road-reports"
        assert client.get(reports, params={"scope_id": OTHER_SCOPE}).status_code == 403
        assert client.post(reports, json={}, headers={"Origin": origin}).status_code == (422 if account == "operator" else 403)
        assert client.post(reports, json={}).status_code == 403
        decision = f'{reports}/{"0" * 64}/decision'
        status = client.post(decision, params={"scope_id": SCOPE}, json={"action": "approve", "note": "Fixture"},
                             headers={"Origin": origin}).status_code
        assert status == (404 if account == "reviewer" else 403)
        publish = f'{reports}/{"0" * 64}/publish'
        status = client.post(publish, params={"scope_id": SCOPE}, headers={"Origin": origin}).status_code
        assert status == (404 if account == "publisher" else 403)
        if account == "analyst":
            response = client.get("/api/v1/analysis/raster/frame", params={
                "scope_id": SCOPE, "source": "era5_land", "window_end": "2025-07-26T20:00:00Z",
            })
            response.raise_for_status()
            frame = response.json()
            tile = frame["tile_url"].format(z=0, x=0, y=0)
            assert client.get(tile).content.startswith(b"\x89PNG")
            assert guest.get(tile).status_code == 401
            check_graph(client)
        if account == "operator":
            check_scenario(client, origin)
        if account == "publisher":
            revoked = {subject: grant for subject, grant in grants.items() if "road_status.publish" not in grant["permissions"]}
            write(grants_path, json.dumps(revoked), 0o644)
            assert not client.get("/api/v1/me").json()["authenticated"]
            assert client.get(reports, params={"scope_id": SCOPE}).status_code == 401
        else:
            assert client.post("/api/v1/auth/logout", headers={"Origin": origin}).status_code == 204
            assert not client.get("/api/v1/me").json()["authenticated"]


def check_graph(client):
    release = client.get("/api/v1/impact/releases/latest", params={
        "scope_id": SCOPE, "run_mode": "retrospective",
    }).raise_for_status().json()["release"]
    graph = client.get("/api/v1/impact/basins/4120068000/explain", params={
        "release_id": release["release_id"], "target_time": release["target_times"][0],
    }).raise_for_status().json()["graph"]
    assert graph["status"] == "OK" and graph["graph_version"] == release["graph_version"] and graph["rows"], (
        f"Expected graph relations for retrospective graph version {release['graph_version']}, got {graph['status']}."
    )


def check_scenario(client, origin):
    scenarios = "/api/v1/operations/scenarios"
    assert client.get(scenarios, params={"scope_id": SCOPE}).json()["items"] == []
    release = client.get("/api/v1/impact/releases/latest", params={
        "scope_id": SCOPE, "run_mode": "retrospective",
    }).raise_for_status().json()["release"]
    context = {"release_id": release["release_id"], "target_time": release["target_times"][0]}
    points = client.get("/api/v1/routing/release-points", params=context).raise_for_status().json()["points"]
    departure = next(point["access_point_id"] for point in points
                     if point["name"] == "Xốp Cộp" and point["point_type"] == "settlement")
    arrival = next(point["access_point_id"] for point in points if point["name"] == "Bệnh viện Đa khoa khu vực Phù Yên")
    request = {"title": "OIDC smoke", "route": {**context, "origin": departure, "destination": arrival}}
    headers = {"Origin": origin}
    first = client.post(scenarios, json=request, headers=headers).raise_for_status().json()
    same = client.post(scenarios, json=request, headers=headers).raise_for_status().json()
    reopened = client.get(f"{scenarios}/{first['id']}", params={"scope_id": SCOPE}).raise_for_status().json()
    assert first == same == reopened
    assert first["graph_version"] == release["graph_version"] and first["result"]["paths"]
    assert reopened["route"]["release_id"] == context["release_id"]
    assert reopened["route"]["target_time"] == context["target_time"]
    assert len(client.get(scenarios, params={"scope_id": SCOPE}).json()["items"]) == 1


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--network", default="flood-lakehouse_lakehouse")
    args.add_argument("--serve", action="store_true", help="Keep the local dashboard and test accounts available until stopped")
    options = args.parse_args()
    kg_environment = neo4j_environment()
    # Cookies are scoped by host, so keep the local login separate from the default dashboard.
    origin = f"http://{'localhost' if options.serve else '127.0.0.1'}:{WEB_PORT}"
    issuer = f"http://127.0.0.1:{DEX_PORT}/dex"
    prefix = "flood-dashboard-oidc-" + uuid4().hex[:8]
    owner = f"{os.getuid()}:{os.getgid()}"
    passwords = {account: secrets.token_urlsafe(20) for account in ROLES}
    secret = secrets.token_urlsafe(32)

    with TemporaryDirectory(prefix=prefix + "-") as temporary, ExitStack() as stack:
        root = Path(temporary)
        config = {
            "issuer": issuer, "storage": {"type": "memory"}, "web": {"http": f"0.0.0.0:{DEX_PORT}"},
            "oauth2": {"passwordConnector": "local", "skipApprovalScreen": True},
            "enablePasswordDB": True,
            "staticClients": [{"id": "dashboard-smoke", "secret": secret, "name": "Dashboard smoke",
                               "redirectURIs": [origin + "/api/v1/auth/callback"]}],
            "staticPasswords": [],
        }
        for account, password in passwords.items():
            hashed = subprocess.run(["htpasswd", "-niBC", "10", account], check=True, text=True,
                                    input=password + "\n", stdout=subprocess.PIPE).stdout.strip().split(":", 1)[1]
            config["staticPasswords"].append({
                "email": account + "@floodlake.test", "username": account, "userID": str(uuid4()), "hash": hashed,
            })
        dex_config = root / "dex.json"
        write(dex_config, json.dumps(config))
        dex = prefix + "-dex"
        container(stack, dex, "--network", options.network, "--publish", f"127.0.0.1:{DEX_PORT}:{DEX_PORT}",
                  "--publish", f"127.0.0.1:{WEB_PORT}:{WEB_PORT}",
                  "--volume", f"{dex_config}:/tmp/smoke-config:ro,Z",
                  "--user", owner,
                  "--entrypoint", "dex", DEX_IMAGE, "serve", "/tmp/smoke-config")
        wait_http(issuer + "/.well-known/openid-configuration")

        grants = {}
        with httpx.Client(base_url=issuer, trust_env=False) as discovery:
            for account, password in passwords.items():
                # Only the disposable Dex enables this grant to look up its opaque subject IDs.
                token = discovery.post(issuer + "/token", auth=("dashboard-smoke", secret), data={"grant_type": "password", "scope": "openid",
                                       "username": account + "@floodlake.test", "password": password}).raise_for_status()
                user = discovery.get(issuer + "/userinfo", headers={
                    "Authorization": "Bearer " + token.json()["access_token"],
                }).raise_for_status().json()
                grants[user["sub"]] = {"roles": ["analyst" if account == "analyst" else "officer"],
                                       "scopes": [SCOPE], "permissions": ROLES[account]}
        if options.serve:
            # Password grant is only used while provisioning the scope map.
            del config["oauth2"]["passwordConnector"]
            write(dex_config, json.dumps(config))
            docker("restart", dex)
            wait_http(issuer + "/.well-known/openid-configuration")

        grants_path = root / "grants.json"
        write(grants_path, json.dumps(grants), 0o644)
        container(stack, prefix + "-redis", "--network", f"container:{dex}", "redis:7.4-alpine",
                  "redis-server", "--bind", "127.0.0.1", "--save", "", "--appendonly", "no")
        env = root / "dashboard.env"
        write(env, "\n".join([
            f"DASHBOARD_PUBLIC_ORIGIN={origin}", f"DASHBOARD_OIDC_ISSUER={issuer}",
            f"DASHBOARD_OIDC_STATE_SECRET={secrets.token_urlsafe(32)}", f"DASHBOARD_OIDC_CLIENT_SECRET={secret}",
            "DASHBOARD_OIDC_CLIENT_ID=dashboard-smoke", "DASHBOARD_GRANTS_FILE=/smoke/grants.json",
            "DASHBOARD_REDIS_URL=redis://redis:6379/0", "DASHBOARD_SESSION_REDIS_URL=redis://127.0.0.1:6379/0",
            "DASHBOARD_TRINO_URL=http://trino:8080",
            "DASHBOARD_ROUTING_URL=http://dashboard-routing:8099",
            *kg_environment,
        ]) + "\n")
        (root / "operations").mkdir()
        container(stack, prefix + "-api", "--network", f"container:{dex}", "--user", owner, "--env-file", str(env),
                  "--volume", f"{grants_path}:/smoke/grants.json:ro,Z",
                  "--volume", f"{root / 'operations'}:/opt/airflow/staging/dashboard-operations:Z",
                  "flood-lakehouse-dashboard-api")
        nginx = root / "nginx.conf"
        write(nginx, smoke_nginx_config(origin, options.serve), 0o644)
        container(stack, prefix + "-web", "--network", f"container:{dex}",
                  "--volume", f"{nginx}:/etc/nginx/conf.d/default.conf:ro,Z", "flood-lakehouse-dashboard-web")
        wait_http(origin + "/api/v1/me")
        if options.serve:
            login_path = "/api/v1/auth/login?workspace=officer"
            alias = httpx.get(f"http://127.0.0.1:{WEB_PORT}" + login_path, timeout=5, follow_redirects=False, trust_env=False)
            assert alias.status_code == 302 and alias.headers["location"] == origin + login_path
            accounts = root / "accounts.json"
            write(accounts, json.dumps({account + "@floodlake.test": password
                                       for account, password in passwords.items()}, indent=2) + "\n")
            states = {}
            for role, account in (("analyst", "analyst"), ("officer", "operator")):
                state_path = root / f"{role}-state.json"
                with closing(login(origin, issuer, account, passwords[account])) as client:
                    export_browser_session(client, origin, state_path)
                states[f"{role}_state"] = str(state_path)
            print(json.dumps({
                "dashboard": origin, "accounts_file": str(accounts), "pid": os.getpid(), **states,
            }), flush=True)
            while True:
                signal.pause()
        check_roles(stack, origin, issuer, passwords, grants, grants_path)
        print(json.dumps({"oidc": "passed", "pkce": "S256", "identities": sorted(passwords),
                          "public_and_scope_checks": "passed", "revocation": "passed", "graph": "passed",
                          "scenario_saved_and_reopened": "passed"}))


def _stop(_signal, _frame):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _stop)
    try:
        main()
    except KeyboardInterrupt:
        pass

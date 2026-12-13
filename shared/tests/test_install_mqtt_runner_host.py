from __future__ import annotations

import re
import subprocess
from pathlib import Path

_INSTALL_SH = (Path(__file__).resolve().parents[2] / "scripts" / "install.sh").read_text()


def _extract_function(name: str) -> str:
    m = re.search(rf"^{re.escape(name)}\(\) \{{.*?^\}}", _INSTALL_SH, re.DOTALL | re.MULTILINE)
    assert m, f"{name}() not found"
    return m.group(0)


def _run(body: str, tmp_path: Path, docker: str = "") -> subprocess.CompletedProcess:
    funcs = "\n".join(
        _extract_function(n)
        for n in (
            "existing_env_value",
            "record_problem",
            "reject_host_alias_message",
            "prompt_runner_mqtt_host",
            "probe_mqtt_from_runner_network",
        )
    )
    script = (
        'set -eu\nHOST_ALIAS_NAME="host.docker.internal"\n'
        f"PROBLEMS_FILE={tmp_path}/problems\n: > \"$PROBLEMS_FILE\"\n"
        "probe_tcp() { echo PROBE_TCP; }\n"
        + docker
        + funcs
        + "\n"
        + body
    )
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True)


class TestPrompts:
    def test_no_prompt_prefills_the_host_alias_for_mqtt(self):
        for line in _INSTALL_SH.splitlines():
            if "MQTT_HOST=" in line and "prompt_" in line:
                assert "SHARED_CONN_HOST_FALLBACK" not in line

    def test_rabbitmq_and_redis_keep_the_fallback(self):
        assert 'RABBITMQ_HOST "RabbitMQ host" "$(shared_conn_default "$env_file" RABBITMQ_HOST SHARED_CONN_RABBITMQ_HOST "$SHARED_CONN_HOST_FALLBACK")"' in _INSTALL_SH

    def test_core_and_archive_use_the_runner_safe_prompt_and_probe(self):
        for fn in ("collect_core_env", "collect_archive_env"):
            block = _extract_function(fn)
            assert "prompt_runner_mqtt_host" in block
            assert "probe_mqtt_from_runner_network" in block

    def test_non_interactive_rejects_host_alias(self, tmp_path):
        r = _run(
            'NON_INTERACTIVE=1\nprompt_string() { printf "%s" "host.docker.internal"; }\n'
            'prompt_runner_mqtt_host "MQTT broker host" ""\ncat "$PROBLEMS_FILE" >&2',
            tmp_path,
        )
        assert "does not resolve" in r.stderr
        assert "MQTT_HOST must not be host.docker.internal" in r.stderr

    def test_non_interactive_accepts_real_host(self, tmp_path):
        r = _run(
            'NON_INTERACTIVE=1\nprompt_string() { printf "%s" "192.168.1.10"; }\n'
            'prompt_runner_mqtt_host "MQTT broker host" ""',
            tmp_path,
        )
        assert r.stdout == "192.168.1.10"
        assert r.stderr == ""

    def test_interactive_reprompts_until_a_real_host(self, tmp_path):
        r = _run(
            "NON_INTERACTIVE=0\nn=0\n"
            'prompt_string() { if [ "$n" = 0 ]; then echo >> "$PROBLEMS_FILE.n"; fi; '
            'if [ -z "$3" ] && [ -f "$PROBLEMS_FILE.second" ]; then printf "mqtt.lan"; '
            'else touch "$PROBLEMS_FILE.second"; printf "host.docker.internal"; fi; }\n'
            'prompt_runner_mqtt_host "MQTT broker host" ""',
            tmp_path,
        )
        assert r.stdout == "mqtt.lan"
        assert "hostname or LAN IP" in r.stderr


class TestProbe:
    def test_unresolvable_host_records_a_problem(self, tmp_path):
        docker = (
            'docker() { if [ "$1" = network ]; then return 0; fi; '
            "echo \"nc: bad address 'x'\"; return 1; }\n"
        )
        r = _run('probe_mqtt_from_runner_network x 1883 net\ncat "$PROBLEMS_FILE" >&2', tmp_path, docker)
        assert "does not resolve from a runner container" in r.stderr
        assert "does not resolve from the runner network" in r.stderr

    def test_unreachable_but_resolvable_only_warns(self, tmp_path):
        docker = 'docker() { if [ "$1" = network ]; then return 0; fi; echo timeout; return 1; }\n'
        r = _run('probe_mqtt_from_runner_network x 1883 net\ncat "$PROBLEMS_FILE"', tmp_path, docker)
        assert "not reachable from a runner container" in r.stderr
        assert r.stdout == ""

    def test_reachable(self, tmp_path):
        docker = "docker() { return 0; }\n"
        r = _run("probe_mqtt_from_runner_network x 1883 net", tmp_path, docker)
        assert "reachable from a runner container" in r.stdout

    def test_runs_on_the_given_network_when_it_exists(self, tmp_path):
        docker = f'docker() {{ echo "$*" >> {tmp_path}/args; return 0; }}\n'
        r = _run("probe_mqtt_from_runner_network x 1883 skyfollower-core_default", tmp_path, docker)
        assert "--network skyfollower-core_default" in (tmp_path / "args").read_text()

    def test_blank_host_is_skipped(self, tmp_path):
        r = _run('probe_mqtt_from_runner_network "" 1883 net', tmp_path)
        assert r.stdout == "" and r.stderr == ""


class TestUpgradeWarning:
    def test_do_upgrade_warns_for_core_and_archive_host_alias(self):
        block = _extract_function("do_upgrade")
        assert "core|archive)" in block
        assert "MQTT_HOST=host\\.docker\\.internal" in block
        assert "Ofelia-launched jobs cannot resolve it" in block

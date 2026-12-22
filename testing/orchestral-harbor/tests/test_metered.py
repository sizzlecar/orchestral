import asyncio
import json
import os
import socket
import sys
import tempfile
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import meter_bridge
import metered_agent as adapter
import phase_network
import qualification_report


class MeteredTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.sock = self.root / "meter"
        self.listener = socket.socket(socket.AF_UNIX)
        self.addCleanup(self.listener.close)
        self.listener.bind(str(self.sock))
        for binary in adapter.BINARIES.values():
            path = self.root / binary
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(b"\x7fELFTest")

    def make(self, arm="orch", **kwargs):
        return adapter.Metered(
            clients=self.root,
            endpoint=self.sock,
            arm=arm,
            logs_dir=self.root / "logs",
            model_name="openai/gpt-6-luna",
            **kwargs,
        )

    def test_credential_is_never_copied(self):
        with patch.dict(
            os.environ, {"OPENAI_API_KEY": "private", "HTTP_PROXY": "private"}
        ):
            for arm in adapter.BINARIES:
                env = self.make(arm).provider_env()
                self.assertNotIn("private", env.values())
                self.assertNotIn("HTTP_PROXY", env)
        with self.assertRaises(ValueError):
            self.make(credential_file=self.root / "file")
        self.root.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "private"):
            self.make()

    async def test_native_invocations_use_the_same_meter(self):
        with (
            patch.object(adapter, "task_container", return_value=("t", "n", "id")),
            patch.object(adapter, "docker", return_value="{}"),
        ):
            for arm in adapter.BINARIES:
                agent = self.make(arm)
                agent.exec_as_agent = AsyncMock()
                agent._upload_config_text = AsyncMock()
                await agent.install(SimpleNamespace(session_id="test"))
                process = adapter.ContainerProcess(Path("/tmp/owned"))
                command = agent.command("check $(echo bad)", process)
                self.assertIn("'check $(echo bad)'", command)
                configs = [
                    c.kwargs["content"]
                    for c in agent._upload_config_text.await_args_list
                ]
                self.assertIn("http://127.0.0.1:8191/v1", command + "".join(configs))
                self.assertEqual("/approvals" in command, arm == "orch")
                if arm == "orch":
                    self.assertIn("--input-mode interactive", command)
                    self.assertIn("input_requests_enabled: false", "".join(configs))

    async def test_deny_all_shared_network_never_uses_docker_connect(self):
        agent = self.make()
        agent.task, agent.network, agent.image = "task", "container:owned", "fixture"
        agent.argv = ["binary"]
        agent.variables["HOME"] = "/tmp/client"
        agent.exec_as_agent = AsyncMock()
        with (
            patch.object(adapter, "bridge", return_value=nullcontext()),
            patch.object(adapter, "pids", return_value={"init"}),
            patch.object(adapter, "check_phase", return_value=[]),
            patch.object(adapter, "docker") as docker,
        ):
            context = SimpleNamespace()
            await agent.run(
                "task",
                SimpleNamespace(
                    exec=AsyncMock(return_value=SimpleNamespace(return_code=0))
                ),
                context,
            )
            docker.assert_not_called()
            self.assertEqual(context.metadata["package_hosts"], [])

    async def test_nonzero_client_exit_is_preserved_for_independent_grading(self):
        agent = self.make()
        agent.task, agent.network, agent.image = "task", "container:owned", "fixture"
        agent.argv = ["binary"]
        agent.variables["HOME"] = "/tmp/client"
        env = SimpleNamespace(
            exec=AsyncMock(return_value=SimpleNamespace(return_code=12))
        )
        context = SimpleNamespace()
        with (
            patch.object(adapter, "bridge", return_value=nullcontext()),
            patch.object(adapter, "check_phase", return_value=[]),
            patch.object(adapter, "pids", return_value={"init"}),
        ):
            await agent.run("instruction", env, context)
        self.assertEqual(context.metadata["exit_code"], 12)
        self.assertGreater(context.metadata["elapsed_ms"], 0)

    async def test_service_handoff_requires_matching_locked_instructions_and_clean_exit(
        self,
    ):
        agent = self.make()
        agent.task, agent.network, agent.image = "task", "container:owned", "fixture"
        agent.argv = ["binary"]
        agent.variables["HOME"] = "/tmp/client"
        agent.contract = {
            "name": "kv-store-grpc",
            "instruction_sha256": adapter.hashlib.sha256(b"run").hexdigest(),
        }
        env = SimpleNamespace(
            exec=AsyncMock(return_value=SimpleNamespace(return_code=0))
        )
        with (
            patch.object(adapter, "bridge", return_value=nullcontext()),
            patch.object(adapter, "check_phase", return_value=phase_network.PACKAGES),
            patch.object(
                adapter, "pids", side_effect=[{"init"}, {"init", "server"}] * 2
            ),
        ):
            with self.assertRaises(ValueError):
                await agent.run("other", env, SimpleNamespace())
            env.exec.assert_not_awaited()
            context = SimpleNamespace()
            await agent.run("run", env, context)
            self.assertEqual(context.metadata["handoff_processes"], 1)
            env.exec.return_value = SimpleNamespace(return_code=1)
            with self.assertRaises(RuntimeError):
                await agent.run("run", env, SimpleNamespace())

    async def test_cancellation_before_verification_and_no_network_for_orphans(self):
        for orphan in (False, True):
            agent = self.make()
            agent.task, agent.network, agent.image = "task", "net", "fixture"
            agent.argv = ["binary"]
            agent.variables["HOME"] = "/tmp/client"
            agent.exec_as_agent = AsyncMock(side_effect=asyncio.CancelledError)
            with (
                patch.object(adapter, "bridge", return_value=nullcontext()),
                patch.object(
                    adapter,
                    "pids",
                    side_effect=[{"init"}, {"init", "child"} if orphan else {"init"}],
                ),
                patch.object(
                    adapter.ContainerProcess, "cancel", new_callable=AsyncMock
                ) as cancel,
                patch.object(adapter, "docker") as docker,
            ):
                with self.assertRaises(
                    RuntimeError if orphan else asyncio.CancelledError
                ):
                    await agent.run(
                        "do work",
                        SimpleNamespace(exec=agent.exec_as_agent),
                        SimpleNamespace(),
                    )
                cancel.assert_awaited_once()
                if orphan:
                    docker.assert_not_called()
                else:
                    docker.assert_called_once_with("network", "connect", "net", "task")

    async def test_loopback_relay_streams_and_closes_at_upstream_eof(self):
        path = self.root / "test.sock"

        async def upstream(reader, writer):
            self.assertEqual(await reader.readexactly(5), b"hello")
            writer.write(b"partial")
            await writer.drain()
            self.assertEqual(await reader.readexactly(4), b"more")
            writer.write(b"done")
            writer.close()
            await writer.wait_closed()

        async def handle(reader, writer):
            await meter_bridge.relay(reader, writer, path)

        async with (
            asyncio.timeout(3),
            await asyncio.start_unix_server(upstream, path) as backend,
            await asyncio.start_server(handle, "127.0.0.1", 0) as server,
        ):
            self.assertTrue(backend.is_serving())
            reader, writer = await asyncio.open_connection(
                *server.sockets[0].getsockname()
            )
            writer.write(b"hello")
            self.assertEqual(await reader.readexactly(7), b"partial")
            writer.write(b"more")
            self.assertEqual(await reader.read(), b"done")
            writer.close()
            await writer.wait_closed()

    def test_allowlist_requires_active_harbor_policy_and_expected_hosts(self):
        prefix = (
            "mode: controlled egress\nallowlist: /opt/egress-sidecar/allowlist.txt\n"
        )
        packages = "1 pypi.org\n2 files.pythonhosted.org"
        with patch.object(
            adapter,
            "docker",
            return_value=prefix + "(empty: deny all controlled TCP egress)",
        ):
            self.assertEqual(adapter.check_phase("container:net"), [])
        self.assertEqual(
            phase_network.policy_for("query-optimize"), {"network_mode": "no-network"}
        )
        with self.assertRaises(ValueError):
            phase_network.policy_for("not-a-task")
        with patch.object(adapter, "docker", return_value=prefix + packages):
            self.assertEqual(
                adapter.check_phase("container:net"), phase_network.PACKAGES
            )
        for lines in [
            "mode: allow-all",
            prefix,
            prefix + packages + "\n3 unexpected.test",
        ]:
            with (
                patch.object(adapter, "docker", return_value=lines),
                self.assertRaises(RuntimeError),
            ):
                adapter.check_phase("container:net")

    def test_phase_override_retains_task_budgets_and_verifier(self):
        import tomllib

        fixture = self.root / next(iter(phase_network.POLICIES))
        fixture.mkdir()
        original = "[agent]\ntimeout_sec = 12.0\n[verifier]\ntimeout_sec = 30.0\n"
        (fixture / "task.toml").write_text(original)
        target = self.root / "copy"
        phase_network.prepare(fixture, target)
        cfg = tomllib.loads((target / "task.toml").read_text())
        self.assertEqual(cfg["agent"].pop("network_mode"), "allowlist")
        self.assertEqual(cfg["agent"].pop("allowed_hosts"), phase_network.PACKAGES)
        self.assertEqual(cfg, tomllib.loads(original))
        self.assertEqual((fixture / "task.toml").read_text(), original)

    def test_normal_verifier_network_does_not_qualify_a_service(self):
        for name in phase_network.SERVICE_VERIFIERS:
            fixture = self.root / name
            fixture.mkdir()
            (fixture / "task.toml").write_text("[agent]\n[verifier]\n[environment]\n")
            for service in (False, True):
                target = self.root / str(service) / name
                prepared = phase_network.prepare(fixture, target, service=service)
                path = self.root / "frozen.json"
                path.write_text(
                    json.dumps(
                        {
                            "task_dir": str(target),
                            "name": name,
                            "tree": prepared["built"],
                        }
                    )
                )
                if service:
                    self.assertEqual(adapter.execution_contract(path)["name"], name)
                else:
                    with self.assertRaisesRegex(ValueError, "unqualified"):
                        adapter.execution_contract(path)
        with self.assertRaises(ValueError):
            phase_network.service_policy("cancel-async-tasks")

    def test_reject_missing_or_duplicate_oracles(self):
        paths = []
        agent = self.root / "agent"
        agent.mkdir()
        (agent / "oracle.txt").write_text("done")
        for i in range(3):
            path = self.root / f"{i}.json"
            data = {
                "agent_info": {"name": "oracle"},
                "verifier_result": {"rewards": {"reward": 1.0}},
                "task_name": "case",
                "started_at": f"2026-12-20T01:0{i}:00Z",
                "finished_at": f"2026-12-20T01:0{i}:30Z",
            }
            path.write_text(json.dumps(data))
            paths.append(path)
        self.assertEqual(len(qualification_report.consecutive(paths, "case")), 3)
        (agent / "exit-code.txt").write_text("127")
        rows = qualification_report.consecutive(paths, "case")
        self.assertEqual({(r["reward"], r["oracle_exit"]) for r in rows}, {(1, 127)})
        for bad in [paths[:2], [*paths[:2], paths[0]]]:
            with self.assertRaises(ValueError):
                qualification_report.consecutive(bad, "case")
        data["exception_info"] = {"exception_type": "Timeout"}
        paths[-1].write_text(json.dumps(data))
        with self.assertRaises(ValueError):
            qualification_report.consecutive(paths, "case")

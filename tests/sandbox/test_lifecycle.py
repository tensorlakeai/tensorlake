"""Integration tests for sandbox lifecycle management APIs.

Runs against the Tensorlake cloud API (or the URL in TENSORLAKE_API_URL).
Requires TENSORLAKE_API_KEY to be set.

Usage:
    TENSORLAKE_API_KEY=... poetry run python tests/sandbox/test_lifecycle.py
    TENSORLAKE_API_URL=https://api.tensorlake.ai TENSORLAKE_API_KEY=... poetry run python tests/sandbox/test_lifecycle.py
"""

import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from tensorlake.image.sandbox_builder import (
    SandboxImageBuildError,
    build_sandbox_image,
    delete_sandbox_image,
)
from tensorlake.sandbox import (
    NetworkConfig,
    PoolContainerInfo,
    PoolInUseError,
    PoolNotFoundError,
    Sandbox,
    SandboxClient,
    SandboxNotFoundError,
    SandboxStatus,
)

_SANDBOX_IMAGE = os.environ.get("TENSORLAKE_SANDBOX_IMAGE", "tensorlake/ubuntu-minimal")
_SANDBOX_CPUS = 1.0
_SANDBOX_MEMORY_MB = 1024
_SANDBOX_DISK_MB = 10240
_STALE_RESOURCE_GRACE_SECS = int(
    os.environ.get("TENSORLAKE_TEST_CLEANUP_GRACE_SECS", "60")
)
_CLEANUP_ALL_TEST_RESOURCES = os.environ.get(
    "TENSORLAKE_TEST_CLEANUP_ALL", ""
).lower() in {"1", "true", "yes"}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _poll_sandbox_status(
    client: SandboxClient,
    sandbox_id: str,
    target: SandboxStatus,
    timeout: float = 120.0,
    interval: float = 1.0,
) -> SandboxStatus:
    """Poll until the sandbox reaches *target* status or times out."""
    deadline = time.time() + timeout
    status = None
    while time.time() < deadline:
        info = client.get(sandbox_id)
        status = info.status
        if status == target:
            return status
        time.sleep(interval)
    raise TimeoutError(
        f"Sandbox {sandbox_id} did not reach {target} within {timeout}s "
        f"(last status: {status})"
    )


def _is_running_container(container: PoolContainerInfo) -> bool:
    """Return True when a pool container is in the running state."""
    return container.state.lower() == "running"


def _poll_pool_containers(
    client: SandboxClient,
    pool_id: str,
    min_count: int,
    timeout: float = 120.0,
    interval: float = 1.0,
    *,
    require_running: bool = False,
) -> list[PoolContainerInfo]:
    """Poll until the pool has at least *min_count* containers or times out."""
    deadline = time.time() + timeout
    containers = []
    while time.time() < deadline:
        detail = client.get_pool(pool_id)
        containers = detail.containers or []
        ready = (
            [c for c in containers if _is_running_container(c)]
            if require_running
            else containers
        )
        if len(ready) >= min_count:
            return containers
        time.sleep(interval)
    summary = [(c.id, c.state, c.sandbox_id) for c in containers]
    raise TimeoutError(
        f"Pool {pool_id} did not reach {min_count} "
        f"{'running ' if require_running else ''}containers within {timeout}s "
        f"(last containers: {summary})"
    )


def _get_pool_containers(
    client: SandboxClient, pool_id: str
) -> list[PoolContainerInfo]:
    """Return current containers for a pool."""
    detail = client.get_pool(pool_id)
    return detail.containers or []


def _warm_containers(containers: list[PoolContainerInfo]) -> list[PoolContainerInfo]:
    """Filter to warm (unclaimed) containers."""
    return [c for c in containers if c.sandbox_id is None]


def _claimed_containers(containers: list[PoolContainerInfo]) -> list[PoolContainerInfo]:
    """Filter to claimed (sandbox-assigned) containers."""
    return [c for c in containers if c.sandbox_id is not None]


def _is_stale(created_at: datetime | None, cutoff: datetime) -> bool:
    return created_at is None or created_at < cutoff


def _is_older_than_cleanup_grace(created_at: datetime | None, cutoff: datetime) -> bool:
    return created_at is not None and created_at < cutoff


def _is_test_sandbox(info) -> bool:
    return (
        bool(_SANDBOX_IMAGE)
        and info.image == _SANDBOX_IMAGE
        and info.entrypoint == ["sleep", "300"]
        and info.resources.memory_mb == _SANDBOX_MEMORY_MB
    )


def _is_test_pool(info) -> bool:
    return (
        bool(_SANDBOX_IMAGE)
        and info.image == _SANDBOX_IMAGE
        and info.entrypoint == ["sleep", "300"]
        and info.resources.memory_mb == _SANDBOX_MEMORY_MB
    )


def _cleanup_stale_test_resources(client: SandboxClient) -> None:
    """Remove old integration-test resources left by interrupted CI runs."""
    cutoff = datetime.now(timezone.utc) - timedelta(seconds=_STALE_RESOURCE_GRACE_SECS)
    pool_ids: set[str] = set()

    try:
        for sandbox in client.list():
            if sandbox.status != SandboxStatus.TERMINATED and (
                (
                    _CLEANUP_ALL_TEST_RESOURCES
                    and _is_older_than_cleanup_grace(sandbox.created_at, cutoff)
                )
                or (_is_test_sandbox(sandbox) and _is_stale(sandbox.created_at, cutoff))
            ):
                try:
                    client.delete(sandbox.sandbox_id)
                except Exception:
                    pass
    except Exception:
        pass

    try:
        for pool in client.list_pools():
            if (
                _CLEANUP_ALL_TEST_RESOURCES
                and _is_older_than_cleanup_grace(pool.created_at, cutoff)
            ) or (_is_test_pool(pool) and _is_stale(pool.created_at, cutoff)):
                pool_ids.add(pool.pool_id)
    except Exception:
        pass

    if not pool_ids:
        return

    # Give sandbox deletes a short chance to release pool claims, then remove
    # stale pools that may still be holding warm containers against quota.
    for _ in range(5):
        if not pool_ids:
            break
        time.sleep(2)
        remaining_pool_ids: set[str] = set()
        for pool_id in pool_ids:
            try:
                client.delete_pool(pool_id)
            except Exception:
                remaining_pool_ids.add(pool_id)
        pool_ids = remaining_pool_ids


def setUpModule():
    api_url = os.environ.get("TENSORLAKE_API_URL", "http://localhost:8900")
    client = SandboxClient(api_url=api_url)
    try:
        _cleanup_stale_test_resources(client)
    finally:
        client.close()


# ---------------------------------------------------------------------------
# Base Test Class
# ---------------------------------------------------------------------------


class BaseSandboxTest(unittest.TestCase):
    client: SandboxClient

    @classmethod
    def setUpClass(cls):
        api_url = os.environ.get("TENSORLAKE_API_URL", "http://localhost:8900")
        cls.client = SandboxClient(api_url=api_url)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()


# ---------------------------------------------------------------------------
# TestSandboxImages
# ---------------------------------------------------------------------------


class TestSandboxImages(BaseSandboxTest):
    def _assert_failed_build_advice(
        self,
        dockerfile_text: str,
        expected_advice: str,
        *,
        memory_mb: int = 1024,
        builder_disk_mb: int | None = None,
    ):
        registered_name = f"sdk-python-failed-build-test-{uuid4().hex[:8]}"

        with tempfile.TemporaryDirectory() as tmpdir:
            dockerfile_path = Path(tmpdir) / "Dockerfile"
            dockerfile_path.write_text(dockerfile_text, encoding="utf-8")

            try:
                with self.assertRaises(SandboxImageBuildError) as cm:
                    build_sandbox_image(
                        str(dockerfile_path),
                        registered_name=registered_name,
                        cpus=1.0,
                        memory_mb=memory_mb,
                        builder_disk_mb=builder_disk_mb,
                    )
                self.assertIn(expected_advice, str(cm.exception))
            finally:
                try:
                    delete_sandbox_image(registered_name)
                except Exception:
                    pass

    def test_create_run_then_delete_sandbox_images(self):
        suffix = uuid4().hex[:8]
        scenarios = [
            (
                "regular",
                f"sdk-python-delete-test-{suffix}",
                False,
                "/tmp/python-delete-acceptance",
                "python regular build acceptance",
            ),
            (
                "docker-compat",
                f"sdk-python-docker-compat-delete-test-{suffix}",
                True,
                "/tmp/python-docker-compat-delete-acceptance",
                "python docker compat build acceptance",
            ),
        ]

        created_images: list[str] = []
        try:
            for (
                label,
                registered_name,
                docker_compat,
                marker_path,
                marker_text,
            ) in scenarios:
                with self.subTest(label=label):
                    try:
                        with tempfile.TemporaryDirectory() as tmpdir:
                            dockerfile_path = Path(tmpdir) / "Dockerfile"
                            dockerfile_path.write_text(
                                "FROM tensorlake/ubuntu-minimal\n"
                                f"RUN printf '{marker_text}\\n' > {marker_path}\n",
                                encoding="utf-8",
                            )

                            build_sandbox_image(
                                str(dockerfile_path),
                                registered_name=registered_name,
                                cpus=1.0,
                                memory_mb=1024,
                                docker_compat=docker_compat,
                            )
                            created_images.append(registered_name)

                            sandbox: Sandbox | None = None
                            try:
                                sandbox = self.client.create_and_connect(
                                    image=registered_name,
                                    cpus=1.0,
                                    memory_mb=1024,
                                    disk_mb=_SANDBOX_DISK_MB,
                                    entrypoint=["sleep", "300"],
                                    request_timeout=120,
                                )
                                result = sandbox.run("cat", args=[marker_path])
                                self.assertEqual(result.exit_code, 0)
                                self.assertEqual(result.stdout.strip(), marker_text)
                            finally:
                                if sandbox is not None:
                                    sandbox_id = sandbox.sandbox_id
                                    sandbox.terminate()
                                    _poll_sandbox_status(
                                        self.client,
                                        sandbox_id,
                                        SandboxStatus.TERMINATED,
                                        timeout=30,
                                    )
                    finally:
                        if registered_name in created_images:
                            delete_sandbox_image(registered_name)
                            created_images.remove(registered_name)
        finally:
            for registered_name in created_images:
                try:
                    delete_sandbox_image(registered_name)
                except Exception:
                    pass

    def test_build_failure_reports_builder_disk_space_advice(self):
        self._assert_failed_build_advice(
            "FROM tensorlake/ubuntu-minimal\n"
            "RUN dd if=/dev/zero of=/tmp/tensorlake-diagnostic-disk-fill bs=1M count=50000\n",
            "The builder sandbox ran out of disk space.",
            builder_disk_mb=30720,
        )

    def test_build_failure_reports_builder_memory_advice(self):
        self._assert_failed_build_advice(
            "FROM python:3.12-slim\n"
            "RUN python - <<'PY'\n"
            "chunks = []\n"
            "while True:\n"
            "    chunk = bytearray(128 * 1024 * 1024)\n"
            "    for index in range(0, len(chunk), 4096):\n"
            "        chunk[index] = 1\n"
            "    chunks.append(chunk)\n"
            "PY\n",
            "The builder sandbox ran out of memory.",
            memory_mb=1024,
        )


# ---------------------------------------------------------------------------
# TestSandboxLifecycle
# ---------------------------------------------------------------------------


_SANDBOX_NETWORK_POLICY = NetworkConfig(
    allow_internet_access=False, deny_out=["198.51.100.0/24"]
)


class TestSandboxLifecycle(BaseSandboxTest):
    """Create a sandbox, verify it transitions to Running, delete it,
    verify it transitions to Terminated."""

    sandbox_id: str | None = None

    @classmethod
    def tearDownClass(cls):
        if cls.sandbox_id:
            try:
                cls.client.delete(cls.sandbox_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_sandbox(self):
        resp = self.client.create(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            allow_internet_access=False,
            deny_out=["198.51.100.0/24"],
        )
        self.assertIsNotNone(resp.sandbox_id)
        self.assertIn(resp.status, (SandboxStatus.PENDING, SandboxStatus.RUNNING))
        self.__class__.sandbox_id = resp.sandbox_id

    def test_2_get_sandbox(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        info = self.client.get(self.__class__.sandbox_id)
        self.assertEqual(info.sandbox_id, self.__class__.sandbox_id)
        self.assertIn(info.status, (SandboxStatus.PENDING, SandboxStatus.RUNNING))
        # The server reports the policy as ``network_policy``; this is the
        # sandbox-level counterpart of the pool round-trip below.
        self.assertEqual(info.network_policy, _SANDBOX_NETWORK_POLICY)

    def test_3_list_sandboxes(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        sandboxes = self.client.list()
        ids = [s.sandbox_id for s in sandboxes]
        self.assertIn(self.__class__.sandbox_id, ids)
        listed = next(s for s in sandboxes if s.sandbox_id == self.__class__.sandbox_id)
        self.assertEqual(listed.network_policy, _SANDBOX_NETWORK_POLICY)

    def test_4_sandbox_transitions_to_running(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        status = _poll_sandbox_status(
            self.client, self.__class__.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        self.assertEqual(status, SandboxStatus.RUNNING)

    def test_5_delete_sandbox(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        self.client.delete(self.__class__.sandbox_id)

    def test_6_sandbox_transitions_to_terminated(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_5")
        status = _poll_sandbox_status(
            self.client, self.__class__.sandbox_id, SandboxStatus.TERMINATED, timeout=30
        )
        self.assertEqual(status, SandboxStatus.TERMINATED)

    def test_7_delete_nonexistent_sandbox(self):
        with self.assertRaises(SandboxNotFoundError):
            self.client.delete("nonexistent-sandbox-id-000")


# ---------------------------------------------------------------------------
# TestPoolLifecycle
# ---------------------------------------------------------------------------


class TestPoolLifecycle(BaseSandboxTest):
    """CRUD lifecycle for sandbox pools."""

    pool_id: str | None = None

    @classmethod
    def tearDownClass(cls):
        if cls.pool_id:
            try:
                cls.client.delete_pool(cls.pool_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_pool(self):
        resp = self.client.create_pool(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            network=NetworkConfig(allow_internet_access=False),
        )
        self.assertIsNotNone(resp.pool_id)
        self.__class__.pool_id = resp.pool_id

    def test_2_get_pool(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        info = self.client.get_pool(self.__class__.pool_id)
        self.assertEqual(info.pool_id, self.__class__.pool_id)
        self.assertEqual(info.image, _SANDBOX_IMAGE)
        self.assertAlmostEqual(info.resources.cpus, _SANDBOX_CPUS, places=2)
        self.assertEqual(info.resources.memory_mb, _SANDBOX_MEMORY_MB)
        self.assertEqual(
            info.network_policy,
            NetworkConfig(allow_internet_access=False),
        )

    def test_3_list_pools(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        pools = self.client.list_pools()
        ids = [p.pool_id for p in pools]
        self.assertIn(self.__class__.pool_id, ids)
        pool = next(p for p in pools if p.pool_id == self.__class__.pool_id)
        self.assertEqual(
            pool.network_policy,
            NetworkConfig(allow_internet_access=False),
        )

    def test_4_update_pool(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        updated = self.client.update_pool(
            pool_id=self.__class__.pool_id,
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=2048,
            disk_mb=_SANDBOX_DISK_MB,
            warm_containers=1,
        )
        self.assertEqual(updated.resources.memory_mb, 2048)
        self.assertEqual(updated.warm_containers, 1)
        self.assertEqual(
            updated.network_policy,
            NetworkConfig(allow_internet_access=False),
        )

    def test_5_delete_pool(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        self.client.delete_pool(self.__class__.pool_id)
        self.__class__.pool_id = None

    def test_6_delete_nonexistent_pool(self):
        with self.assertRaises(PoolNotFoundError):
            self.client.delete_pool("nonexistent-pool-id-000")


# ---------------------------------------------------------------------------
# TestPoolWithSandboxes
# ---------------------------------------------------------------------------


class TestPoolWithSandboxes(BaseSandboxTest):
    """Create a sandbox from a pool, verify it runs, delete sandbox
    then pool."""

    pool_id: str | None = None
    sandbox_id: str | None = None

    @classmethod
    def tearDownClass(cls):
        if cls.sandbox_id:
            try:
                cls.client.delete(cls.sandbox_id)
            except Exception:
                pass
        if cls.pool_id:
            try:
                cls.client.delete_pool(cls.pool_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_pool(self):
        resp = self.client.create_pool(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            warm_containers=1,
        )
        self.assertIsNotNone(resp.pool_id)
        self.__class__.pool_id = resp.pool_id

    def test_2_create_sandbox_from_pool(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        resp = self.client.claim(self.__class__.pool_id)
        self.assertIsNotNone(resp.sandbox_id)
        self.assertIn(resp.status, (SandboxStatus.PENDING, SandboxStatus.RUNNING))
        self.__class__.sandbox_id = resp.sandbox_id

    def test_3_sandbox_from_pool_reaches_running(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_2")
        status = _poll_sandbox_status(
            self.client, self.__class__.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        self.assertEqual(status, SandboxStatus.RUNNING)

    def test_4_cannot_delete_pool_with_active_sandbox(self):
        """Pool deletion should fail while a sandbox is running."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_2")
        with self.assertRaises(PoolInUseError):
            self.client.delete_pool(self.__class__.pool_id)

    def test_5_delete_sandbox_then_pool(self):
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_2")
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")

        self.client.delete(self.__class__.sandbox_id)
        _poll_sandbox_status(
            self.client, self.__class__.sandbox_id, SandboxStatus.TERMINATED, timeout=30
        )
        self.__class__.sandbox_id = None

        self.client.delete_pool(self.__class__.pool_id)
        self.__class__.pool_id = None


# ---------------------------------------------------------------------------
# TestWarmContainers
# ---------------------------------------------------------------------------


class TestWarmContainers(BaseSandboxTest):
    """Verify warm container behaviour.

    1. Pool with warm_containers=1 creates exactly one idle container.
    2. Creating a sandbox claims the warm container (sandbox_id set on it).
    3. A replacement warm container is created to maintain the warm count.
    4. Deleting the sandbox terminates its container in the pool.
    """

    pool_id: str | None = None
    sandbox_id: str | None = None
    warm_container_id: str | None = None

    @classmethod
    def tearDownClass(cls):
        if cls.sandbox_id:
            try:
                cls.client.delete(cls.sandbox_id)
            except Exception:
                pass
        if cls.pool_id:
            try:
                cls.client.delete_pool(cls.pool_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_pool_with_one_warm_container(self):
        resp = self.client.create_pool(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            warm_containers=1,
        )
        self.assertIsNotNone(resp.pool_id)
        self.__class__.pool_id = resp.pool_id

    def test_2_warm_container_is_created(self):
        """Exactly one warm container should be spun up, unassigned."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        # Pool claims require a running warm container.
        containers = _poll_pool_containers(
            self.client,
            self.__class__.pool_id,
            min_count=1,
            timeout=60,
            require_running=True,
        )
        self.assertEqual(len(containers), 1)
        self.assertTrue(_is_running_container(containers[0]))
        self.assertIsNone(containers[0].sandbox_id)
        self.__class__.warm_container_id = containers[0].id

    def test_3_sandbox_claims_warm_container(self):
        """Creating a sandbox from the pool should claim the warm container."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        self.assertIsNotNone(self.__class__.warm_container_id, "Depends on test_2")

        resp = self.client.claim(self.__class__.pool_id)
        self.assertIsNotNone(resp.sandbox_id)
        self.__class__.sandbox_id = resp.sandbox_id

        status = _poll_sandbox_status(
            self.client, resp.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        self.assertEqual(status, SandboxStatus.RUNNING)

        # The original warm container should now have sandbox_id set.
        detail = self.client.get_pool(self.__class__.pool_id)
        claimed = [
            c
            for c in (detail.containers or [])
            if c.id == self.__class__.warm_container_id
        ]
        self.assertEqual(len(claimed), 1, "Warm container should still exist")
        self.assertEqual(
            claimed[0].sandbox_id,
            self.__class__.sandbox_id,
            "Warm container should be claimed by the sandbox",
        )

    def test_4_replacement_warm_container_is_created(self):
        """Buffer reconciler should create a new warm container to
        maintain warm_containers=1 after one was claimed."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        self.assertIsNotNone(self.__class__.warm_container_id, "Depends on test_2")

        # Pool should now have 2 containers: 1 claimed + 1 new warm.
        containers = _poll_pool_containers(
            self.client, self.__class__.pool_id, min_count=2, timeout=60
        )
        warm = _warm_containers(containers)
        self.assertGreaterEqual(
            len(warm), 1, "A replacement warm container should be created"
        )
        self.assertNotEqual(warm[0].id, self.__class__.warm_container_id)

    def test_5_delete_sandbox_removes_claimed_container(self):
        """Deleting the sandbox should terminate its claimed container."""
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_3")
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")

        self.client.delete(self.__class__.sandbox_id)
        _poll_sandbox_status(
            self.client, self.__class__.sandbox_id, SandboxStatus.TERMINATED, timeout=30
        )
        self.__class__.sandbox_id = None

        # Wait for the claimed container to be cleaned up. The pool should
        # converge back to exactly 1 warm container (warm_containers=1).
        deadline = time.time() + 30
        while time.time() < deadline:
            containers = _get_pool_containers(self.client, self.__class__.pool_id)
            warm = _warm_containers(containers)
            claimed = _claimed_containers(containers)
            if len(claimed) == 0 and len(warm) == 1:
                break
            time.sleep(1)

        containers = _get_pool_containers(self.client, self.__class__.pool_id)
        self.assertEqual(
            len(_claimed_containers(containers)),
            0,
            "Claimed container should be terminated after sandbox deletion",
        )
        self.assertEqual(
            len(_warm_containers(containers)),
            1,
            "Pool should have exactly 1 warm container after sandbox deletion",
        )

    def test_6_cleanup(self):
        if self.__class__.sandbox_id:
            self.client.delete(self.__class__.sandbox_id)
            self.__class__.sandbox_id = None
        if self.__class__.pool_id:
            time.sleep(2)
            self.client.delete_pool(self.__class__.pool_id)
            self.__class__.pool_id = None


# ---------------------------------------------------------------------------
# TestMaxContainers
# ---------------------------------------------------------------------------


class TestMaxContainers(BaseSandboxTest):
    """Verify max_containers is respected.

    Create a pool with warm_containers=1 and max_containers=2.
    Create two sandboxes (1 claims warm, 1 creates on-demand = 2 total).
    The buffer reconciler should NOT create a replacement warm container
    because we are at max.
    """

    pool_id: str | None = None
    sandbox_ids: list[str]

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.sandbox_ids = []

    @classmethod
    def tearDownClass(cls):
        for sid in cls.sandbox_ids:
            try:
                cls.client.delete(sid)
            except Exception:
                pass
        if cls.pool_id:
            try:
                # Wait for sandbox termination before deleting pool.
                time.sleep(3)
                cls.client.delete_pool(cls.pool_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_pool_with_max(self):
        resp = self.client.create_pool(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            warm_containers=1,
            max_containers=2,
        )
        self.assertIsNotNone(resp.pool_id)
        self.__class__.pool_id = resp.pool_id

    def test_2_warm_container_created(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        containers = _poll_pool_containers(
            self.client,
            self.__class__.pool_id,
            min_count=1,
            timeout=60,
            require_running=True,
        )
        self.assertEqual(len(containers), 1)
        self.assertIsNone(containers[0].sandbox_id)

    def test_3_create_two_sandboxes(self):
        """First sandbox claims the warm container, second claims
        the replacement warm. Both should reach Running."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")

        # Sandbox 1 claims the initial warm container.
        resp1 = self.client.claim(self.__class__.pool_id)
        self.assertIsNotNone(resp1.sandbox_id)
        self.__class__.sandbox_ids.append(resp1.sandbox_id)
        status = _poll_sandbox_status(
            self.client, resp1.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        self.assertEqual(status, SandboxStatus.RUNNING)

        # Wait for the reconciler to create a running replacement warm
        # container before creating sandbox 2, so it can claim the warm
        # container instead of creating an on-demand container.
        _poll_pool_containers(
            self.client,
            self.__class__.pool_id,
            min_count=2,
            timeout=60,
            require_running=True,
        )

        # Sandbox 2 claims the replacement warm container.
        resp2 = self.client.claim(self.__class__.pool_id)
        self.assertIsNotNone(resp2.sandbox_id)
        self.__class__.sandbox_ids.append(resp2.sandbox_id)
        status = _poll_sandbox_status(
            self.client, resp2.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        self.assertEqual(status, SandboxStatus.RUNNING)

    def test_4_no_warm_replacement_at_max(self):
        """At max_containers=2 with 2 claimed, no replacement warm
        container should be created."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")

        # Give the reconciler several cycles to stabilize.
        time.sleep(5)

        containers = _get_pool_containers(self.client, self.__class__.pool_id)
        self.assertEqual(
            len(containers),
            2,
            f"Pool should have exactly 2 containers (max), got {len(containers)}",
        )
        warm = _warm_containers(containers)
        self.assertEqual(
            len(warm),
            0,
            "No warm containers should exist when at max capacity",
        )

    def test_5_cleanup(self):
        for sid in list(self.__class__.sandbox_ids):
            self.client.delete(sid)
        self.__class__.sandbox_ids.clear()
        if self.__class__.pool_id:
            # Wait for sandbox containers to terminate.
            time.sleep(3)
            try:
                self.client.delete_pool(self.__class__.pool_id)
            except PoolNotFoundError:
                # This is a cleanup step, and the server can already have
                # removed the pool after the claimed containers terminate.
                pass
            self.__class__.pool_id = None


# ---------------------------------------------------------------------------
# TestPoolDeletion
# ---------------------------------------------------------------------------


class TestPoolDeletion(BaseSandboxTest):
    """Verify that deleting a pool cleans up its warm containers."""

    pool_id: str | None = None

    @classmethod
    def tearDownClass(cls):
        if cls.pool_id:
            try:
                cls.client.delete_pool(cls.pool_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_pool_with_warm_containers(self):
        resp = self.client.create_pool(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            warm_containers=2,
        )
        self.assertIsNotNone(resp.pool_id)
        self.__class__.pool_id = resp.pool_id

    def test_2_warm_containers_exist(self):
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")
        containers = _poll_pool_containers(
            self.client, self.__class__.pool_id, min_count=2, timeout=60
        )
        self.assertEqual(len(containers), 2)
        for c in containers:
            self.assertIsNone(c.sandbox_id)

    def test_3_delete_pool_cleans_up(self):
        """Deleting the pool should succeed and the pool should no longer
        exist."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")

        self.client.delete_pool(self.__class__.pool_id)

        with self.assertRaises(PoolNotFoundError):
            self.client.get_pool(self.__class__.pool_id)

        self.__class__.pool_id = None


# ---------------------------------------------------------------------------
# TestSandboxTimeout
# ---------------------------------------------------------------------------


class TestSandboxTimeout(BaseSandboxTest):
    """Verify that a sandbox claimed from a pool with a short timeout
    is automatically suspended after the timeout elapses.

    1. Create a pool with timeout_secs=30 and warm_containers=1.
    2. Wait for the warm container, then claim a sandbox.
    3. Verify the sandbox reaches Running.
    4. Wait 35 seconds for the timeout to expire.
    5. Verify the sandbox transitions to Suspended.
    """

    pool_id: str | None = None
    sandbox_id: str | None = None

    @classmethod
    def tearDownClass(cls):
        if cls.sandbox_id:
            try:
                cls.client.delete(cls.sandbox_id)
            except Exception:
                pass
        if cls.pool_id:
            try:
                cls.client.delete_pool(cls.pool_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_pool_with_timeout(self):
        resp = self.client.create_pool(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            warm_containers=1,
            timeout_secs=30,
        )
        self.assertIsNotNone(resp.pool_id)
        self.__class__.pool_id = resp.pool_id

    def test_2_claim_sandbox_from_pool(self):
        """Wait for the warm container and claim a sandbox from the pool."""
        self.assertIsNotNone(self.__class__.pool_id, "Depends on test_1")

        _poll_pool_containers(
            self.client,
            self.__class__.pool_id,
            min_count=1,
            timeout=60,
            require_running=True,
        )

        resp = self.client.claim(self.__class__.pool_id)
        self.assertIsNotNone(resp.sandbox_id)
        self.__class__.sandbox_id = resp.sandbox_id

    def test_3_sandbox_reaches_running(self):
        """The claimed sandbox should transition to Running."""
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_2")
        status = _poll_sandbox_status(
            self.client, self.__class__.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        self.assertEqual(status, SandboxStatus.RUNNING)

    def test_4_sandbox_suspended_after_timeout(self):
        """Wait beyond the 30s timeout and verify the sandbox is suspended
        without a terminal outcome."""
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_3")

        # Wait long enough for the 30s timeout to expire.
        time.sleep(35)

        status = _poll_sandbox_status(
            self.client,
            self.__class__.sandbox_id,
            SandboxStatus.SUSPENDED,
            timeout=30,
        )
        self.assertEqual(status, SandboxStatus.SUSPENDED)

        info = self.client.get(self.__class__.sandbox_id)
        self.assertIsNone(
            info.outcome,
            "Suspended sandboxes should not report a terminal outcome",
        )

    def test_5_cleanup(self):
        if self.__class__.sandbox_id:
            self.client.delete(self.__class__.sandbox_id)
            self.__class__.sandbox_id = None
        if self.__class__.pool_id:
            time.sleep(2)
            self.client.delete_pool(self.__class__.pool_id)
            self.__class__.pool_id = None


# ---------------------------------------------------------------------------
# TestNamedSandboxIdentifier
# ---------------------------------------------------------------------------


class TestNamedSandboxIdentifier(BaseSandboxTest):
    """Verify that sandbox identifier and sandbox_id are distinct and that
    sandbox_id always carries the server-assigned UUID, never a human-readable
    name.

    Some tests below are expected to fail until both server and SDK changes are
    deployed (specifically test_4_connect_by_name_sandbox_id_is_uuid, which
    requires the SDK to resolve names to UUIDs on connect).
    """

    sandbox_id: str | None = None
    sandbox_name: str = "tl-integ-named-sbx"

    @classmethod
    def tearDownClass(cls):
        if cls.sandbox_id:
            try:
                cls.client.delete(cls.sandbox_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_1_create_named_sandbox_returns_uuid(self):
        """create() with a name must return a sandbox_id that is the UUID,
        not the human-readable name."""
        resp = self.client.create(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
            name=self.__class__.sandbox_name,
        )
        self.assertIsNotNone(resp.sandbox_id)
        self.assertNotEqual(
            resp.sandbox_id,
            self.__class__.sandbox_name,
            "sandbox_id returned by create() must be the UUID, not the name",
        )
        self.__class__.sandbox_id = resp.sandbox_id

    def test_2_get_by_name_returns_uuid(self):
        """get() with a name must return a SandboxInfo whose sandbox_id is
        the UUID, not the name, and whose name field matches the given name."""
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        info = self.client.get(self.__class__.sandbox_name)
        self.assertEqual(
            info.sandbox_id,
            self.__class__.sandbox_id,
            "sandbox_id from get(name) must equal the UUID returned by create()",
        )
        self.assertNotEqual(
            info.sandbox_id,
            self.__class__.sandbox_name,
            "sandbox_id must never equal the sandbox name",
        )
        self.assertEqual(
            info.name,
            self.__class__.sandbox_name,
            "name field must carry the human-readable name",
        )

    def test_3_connect_by_uuid_sandbox_id_matches(self):
        """Connecting by the UUID must yield a Sandbox whose sandbox_id equals
        that UUID."""
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        sandbox = self.client.connect(identifier=self.__class__.sandbox_id)
        try:
            self.assertEqual(
                sandbox.sandbox_id,
                self.__class__.sandbox_id,
                "sandbox_id must equal the UUID used to connect",
            )
        finally:
            sandbox.close()

    def test_4_connect_by_name_sandbox_id_is_uuid(self):
        """Connecting by name must yield a Sandbox whose sandbox_id is the
        server-assigned UUID, not the name.

        NOTE: This test is expected to fail until the SDK resolves sandbox
        names to UUIDs during connect(). It documents the target behaviour.
        """
        self.assertIsNotNone(self.__class__.sandbox_id, "Depends on test_1")
        sandbox = self.client.connect(identifier=self.__class__.sandbox_name)
        try:
            self.assertNotEqual(
                sandbox.sandbox_id,
                self.__class__.sandbox_name,
                "sandbox_id must be the UUID, not the name",
            )
            self.assertEqual(
                sandbox.sandbox_id,
                self.__class__.sandbox_id,
                "sandbox_id must equal the UUID returned by create()",
            )
        finally:
            sandbox.close()

    def test_5_cleanup(self):
        if self.__class__.sandbox_id:
            self.client.delete(self.__class__.sandbox_id)
            self.__class__.sandbox_id = None


# ---------------------------------------------------------------------------
# TestSandboxRun
# ---------------------------------------------------------------------------


@unittest.skip("TestSandboxRun disabled pending proxy routing fix")
class TestSandboxRun(BaseSandboxTest):
    """Integration tests for Sandbox.run() — the streaming process execution endpoint.

    A single Alpine sandbox is created for the whole class and shared across
    all test methods.  Each test is independent (no ordering dependencies).
    """

    sandbox_id: str | None = None
    sandbox: Sandbox | None = None

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        resp = cls.client.create(
            image=_SANDBOX_IMAGE,
            cpus=_SANDBOX_CPUS,
            memory_mb=_SANDBOX_MEMORY_MB,
            disk_mb=_SANDBOX_DISK_MB,
            entrypoint=["sleep", "300"],
        )
        cls.sandbox_id = resp.sandbox_id
        _poll_sandbox_status(
            cls.client, cls.sandbox_id, SandboxStatus.RUNNING, timeout=60
        )
        cls.sandbox = cls.client.connect(identifier=cls.sandbox_id)

    @classmethod
    def tearDownClass(cls):
        if cls.sandbox is not None:
            cls.sandbox.close()
            cls.sandbox = None
        if cls.sandbox_id:
            try:
                cls.client.delete(cls.sandbox_id)
            except Exception:
                pass
        super().tearDownClass()

    def test_captures_stdout(self):
        result = self.sandbox.run("echo", args=["hello world"])
        self.assertEqual(result.exit_code, 0, f"sandbox {self.sandbox_id}: exit_code")
        self.assertIn(
            "hello world", result.stdout, f"sandbox {self.sandbox_id}: stdout"
        )

    def test_captures_stderr(self):
        result = self.sandbox.run("sh", args=["-c", "echo error-output >&2"])
        self.assertEqual(result.exit_code, 0, f"sandbox {self.sandbox_id}: exit_code")
        self.assertIn(
            "error-output", result.stderr, f"sandbox {self.sandbox_id}: stderr"
        )
        self.assertEqual(
            result.stdout, "", f"sandbox {self.sandbox_id}: stdout should be empty"
        )

    def test_nonzero_exit_code(self):
        result = self.sandbox.run("sh", args=["-c", "exit 42"])
        self.assertEqual(result.exit_code, 42, f"sandbox {self.sandbox_id}: exit_code")

    def test_env_vars(self):
        result = self.sandbox.run(
            "sh",
            args=["-c", "echo $MY_VAR"],
            env={"MY_VAR": "streaming-test-value"},
        )
        self.assertEqual(result.exit_code, 0, f"sandbox {self.sandbox_id}: exit_code")
        self.assertIn(
            "streaming-test-value",
            result.stdout,
            f"sandbox {self.sandbox_id}: stdout",
        )

    def test_working_directory(self):
        result = self.sandbox.run("pwd", working_dir="/tmp")
        self.assertEqual(result.exit_code, 0, f"sandbox {self.sandbox_id}: exit_code")
        self.assertIn("/tmp", result.stdout, f"sandbox {self.sandbox_id}: stdout")

    def test_multiline_output(self):
        result = self.sandbox.run("sh", args=["-c", "printf 'a\\nb\\nc\\n'"])
        self.assertEqual(result.exit_code, 0, f"sandbox {self.sandbox_id}: exit_code")
        lines = result.stdout.splitlines()
        self.assertEqual(
            lines, ["a", "b", "c"], f"sandbox {self.sandbox_id}: stdout lines"
        )

    def test_stdout_and_stderr_independent(self):
        """Lines written to stdout and stderr must be routed to the correct field."""
        result = self.sandbox.run(
            "sh", args=["-c", "echo out-line; echo err-line >&2; echo out-line2"]
        )
        self.assertEqual(result.exit_code, 0, f"sandbox {self.sandbox_id}: exit_code")
        self.assertIn("out-line", result.stdout, f"sandbox {self.sandbox_id}: stdout")
        self.assertIn("out-line2", result.stdout, f"sandbox {self.sandbox_id}: stdout")
        self.assertIn("err-line", result.stderr, f"sandbox {self.sandbox_id}: stderr")
        self.assertNotIn(
            "err-line",
            result.stdout,
            f"sandbox {self.sandbox_id}: stdout should not contain stderr",
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import sys

    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    # Run simple tests first, complex tests last.
    for cls in [
        TestSandboxLifecycle,
        TestPoolLifecycle,
        TestPoolWithSandboxes,
        TestWarmContainers,
        TestMaxContainers,
        TestPoolDeletion,
        TestSandboxTimeout,
        TestNamedSandboxIdentifier,
        TestSandboxRun,
    ]:
        suite.addTests(loader.loadTestsFromTestCase(cls))
    runner = unittest.TextTestRunner(verbosity=2 if "-v" in sys.argv else 1)
    result = runner.run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)

import asyncio
import logging
from typing import Dict, Optional

import httpx2
from ulid import ULID

from dffmpeg.common.http_client import AuthenticatedAsyncClient
from dffmpeg.common.loop_utils import heartbeat_loop
from dffmpeg.common.models import (
    JobRequestMessage,
    JobStatusMessage,
    JobStatusUpdate,
    JobStatusUpdateStatus,
    TransportMetadata,
    VerifyRegistrationMessage,
    WorkerDeregistration,
    WorkerRegistration,
    WorkerVerifyRequest,
)
from dffmpeg.common.version import get_package_version
from dffmpeg.worker.config import WorkerConfig
from dffmpeg.worker.executor import SubprocessJobExecutor
from dffmpeg.worker.job import JobRunner
from dffmpeg.worker.mounts import MountManager
from dffmpeg.worker.transport import WorkerTransportManager

logger = logging.getLogger(__name__)

WORKER_VERSION = get_package_version("dffmpeg-worker")


class Worker:
    """
    Main worker coordinator class.
    """

    def __init__(
        self,
        config: WorkerConfig,
        http_client_cls: type[httpx2.AsyncClient] = httpx2.AsyncClient,
    ):
        self.config = config
        self.client_id = config.client_id
        self.base_url = (
            f"{config.coordinator.scheme}://{config.coordinator.host}:{config.coordinator.port}"
            f"{'' if config.coordinator.path_base.startswith('/') else '/'}{config.coordinator.path_base}"
        )

        logger.info(f"BASE URL: {self.base_url}")

        self.client = AuthenticatedAsyncClient(
            base_url=self.base_url,
            client_id=self.client_id,
            hmac_key=config.hmac_key or "",
            http_client_cls=http_client_cls,
        )
        self.transport_manager = WorkerTransportManager(config.transports)
        self.mount_manager = MountManager(config.mount_management)

        logger.info(f"ClientID: {config.client_id}")

        self._running = False
        self._draining: bool = False
        self._registration_task: Optional[asyncio.Task[None]] = None
        self._transport_task: Optional[asyncio.Task[None]] = None

        self._verified_event = asyncio.Event()
        self._verification_timeout_task: Optional[asyncio.Task[None]] = None

        self.coordinator_paths = {
            "register": "/worker/register",
            "deregister": "/worker/deregister",
            "verify": f"/worker/{self.client_id}/verify",
        }

        self._active_jobs: Dict[ULID, JobRunner] = {}

    async def start(self):
        """Starts the worker operations."""
        logger.info(f"[{self.client_id}] Starting worker...")
        self._running = True
        self._registration_task = asyncio.create_task(self._registration_loop())

        # Keep running until stopped
        while self._running:
            await asyncio.sleep(1)

    async def drain(self):
        """Phase 1: Graceful Drain."""
        logger.info(f"[{self.client_id}] Entering graceful drain state...")

        if not self.config.enable_job_draining:
            logger.info(f"[{self.client_id}] Job draining is disabled by config. Skipping Phase 1.")
            return

        self._draining = True

        # Trigger immediate registration to push draining status to coordinator
        if self._registration_task:
            self._registration_task.cancel()

        # Restart registration loop so it immediately sends the "draining" status
        self._registration_task = asyncio.create_task(self._registration_loop())

        logger.info(
            f"[{self.client_id}] Waiting at least {self.config.min_drain_time_seconds}s "
            "to catch in-flight assignments..."
        )
        await asyncio.sleep(self.config.min_drain_time_seconds)

        active_tasks = [
            j._main_task  # pyright: ignore[reportPrivateUsage]
            for j in self._active_jobs.values()
            if getattr(j, "_main_task", None) is not None
            and j._main_task is not None  # pyright: ignore[reportPrivateUsage]
        ]
        if active_tasks:
            logger.info(f"[{self.client_id}] Draining: Waiting for {len(active_tasks)} active jobs to complete...")
            await asyncio.wait(active_tasks)

        logger.info(
            f"[{self.client_id}] Minimum drain time elapsed and no active jobs remaining. Proceeding to teardown."
        )

    async def stop(self):
        """Phase 2: Fast teardown."""
        logger.info(f"[{self.client_id}] Fast teardown triggered. Killing jobs...")
        self._running = False

        if self._registration_task:
            self._registration_task.cancel()

        await self._stop_transport()

        tasks = [job_runner.cancel(fast_shutdown=True) for job_runner in list(self._active_jobs.values())]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        try:
            logger.info(f"[{self.client_id}] Deregistering...")
            payload_model = WorkerDeregistration(worker_id=self.client_id)
            path = self.coordinator_paths["deregister"]
            body = payload_model.model_dump(mode="json")

            await self.client.post(path, json=body)
        except Exception as e:
            logger.warning(f"Failed to deregister: {e}")

        if not self.client.is_closed:
            await self.client.aclose()

    async def _registration_loop(self):
        """Periodically registers with the coordinator."""
        jitter_bound = min(0.5 * self.config.registration_interval, self.config.jitter)

        async def _action():
            # Check and recover mounts
            await self.mount_manager.refresh_and_recover()

            # Filter paths based on mount status
            healthy_paths = self.mount_manager.get_healthy_paths(self.config.paths)

            # Prepare payload
            payload_model = WorkerRegistration(
                worker_id=self.client_id,
                capabilities=[],  # TODO: Retrieve actual capabilities dynamically
                binaries=list(self.config.binaries.keys()),
                paths=list(healthy_paths.keys()),
                supported_transports=self.transport_manager.transport_names,
                registration_interval=self.config.registration_interval,
                version=WORKER_VERSION,
                status="online" if not self._draining else "draining",
            )

            path = self.coordinator_paths["register"]
            body = payload_model.model_dump(mode="json")

            resp = await self.client.post(path, json=body)

            if resp.status_code == 200:
                data = resp.json()
                new_transport = data.get("transport")
                metadata = data.get("transport_metadata", {})

                if new_transport != self.transport_manager.current_transport_name:
                    logger.info(
                        f"Transport changed from {self.transport_manager.current_transport_name} to {new_transport}"
                    )
                    await self._update_transport(new_transport, metadata)

                # We registered, now wait for the verification message over the transport
                self._verified_event.clear()

                if self._verification_timeout_task:
                    self._verification_timeout_task.cancel()

                self._verification_timeout_task = asyncio.create_task(self._verification_timeout())

            else:
                logger.warning(f"Registration failed: {resp.status_code} - {resp.text}")
                resp.raise_for_status()

        await heartbeat_loop(
            name="registration",
            action=_action,
            is_running=lambda: getattr(self, "_running", False),
            interval=float(self.config.registration_interval),
            jitter_bound=jitter_bound,
            first_immediate=True,
        )

    async def _verification_timeout(self, timeout: float = 15.0):
        """Waits for verification. If it times out, tears down the transport to force a retry."""
        try:
            await asyncio.wait_for(self._verified_event.wait(), timeout=timeout)
            logger.info(f"[{self.client_id}] Handshake verification completed successfully.")
        except asyncio.TimeoutError:
            logger.error(
                f"[{self.client_id}] Did not receive verification message within {timeout}s. Tearing down transport."
            )
            await self._stop_transport()
        except asyncio.CancelledError:
            pass

    async def _update_transport(self, transport_name: str, metadata: TransportMetadata):
        """
        Switches the active transport.

        Args:
            transport_name (str): The name of the new transport to switch to.
            metadata (dict): Metadata required for the transport connection.
        """
        await self._stop_transport()

        try:
            await self.transport_manager.connect(transport_name, metadata)
            self._transport_task = asyncio.create_task(self._listen_loop())

        except Exception as e:
            logger.error(f"Failed to start transport {transport_name}: {e}")

    async def _stop_transport(self):
        """Stops the current transport."""
        if self._transport_task:
            self._transport_task.cancel()
            try:
                await self._transport_task
            except asyncio.CancelledError:
                pass
            self._transport_task = None

        await self.transport_manager.disconnect()

    async def _listen_loop(self):
        """Listens for messages from the transport."""
        logger.info(f"Listening on transport {self.transport_manager.current_transport_name}...")
        try:
            # Process in batches to collapse flapping/duplicate state messages
            async for batch in self.transport_manager.listen_batch(debounce=0.1):
                for message in batch:
                    if isinstance(message, JobRequestMessage):
                        await self._handle_job_request(message)
                    elif isinstance(message, JobStatusMessage):
                        await self._handle_job_status(message)
                    elif isinstance(message, VerifyRegistrationMessage):
                        await self._handle_verify_registration(message)
                    else:
                        logger.debug(f"Ignored message type: {message.message_type}")
        except Exception as e:
            logger.error(f"Transport listener error: {e}")

    async def _handle_verify_registration(self, message: VerifyRegistrationMessage):
        """
        Handles the verification message from the coordinator.
        """
        token = message.payload.registration_token
        logger.info(f"[{self.client_id}] Received verification token via transport. Echoing to coordinator...")

        try:
            payload = WorkerVerifyRequest(registration_token=token)
            path = self.coordinator_paths["verify"]

            resp = await self.client.post(path, json=payload.model_dump(mode="json"))
            resp.raise_for_status()

            self._verified_event.set()
        except Exception as e:
            logger.error(f"[{self.client_id}] Failed to echo verification token: {e}")

    async def _handle_job_request(self, message: JobRequestMessage):
        """
        Handles a new job request.

        Args:
            message (JobRequestMessage): The job request message received.
        """
        job_id_str = message.payload.job_id
        try:
            job_id = ULID.from_str(job_id_str)
        except ValueError:
            logger.error(f"Invalid job ID received: {job_id_str}")
            return

        if job_id in self._active_jobs:
            logger.warning(f"Job {job_id} already exists, ignoring duplicate request.")
            return

        # Explicit reject if draining
        if self._draining:
            logger.info(f"[{self.client_id}] Rejecting job {job_id} because worker is draining")
            try:
                path = f"/jobs/{job_id}/reject"
                await self.client.post(path)
            except Exception as e:
                logger.error(f"Failed to reject job {job_id}: {e}")
            return

        # Validation
        binary_name = message.payload.binary_name
        if binary_name not in self.config.binaries:
            logger.error(f"Job {job_id} requires binary '{binary_name}' which is not configured.")
            await self._report_job_failure(job_id, "failed")
            return

        for path_var in message.payload.paths:
            if path_var not in self.config.paths:
                logger.error(f"Job {job_id} requires path variable '{path_var}' which is not configured.")
                await self._report_job_failure(job_id, "failed")
                return

        try:
            # Prepare Executor
            binary_path = self.config.binaries[binary_name]

            # Filter applicable paths (optimization, though config.paths is likely small enough)
            path_map = {k: v for k, v in self.config.paths.items() if k in message.payload.paths}

            executor = SubprocessJobExecutor(
                job_id=str(job_id),
                binary_path=binary_path,
                arguments=message.payload.arguments,
                path_map=path_map,
                working_directory=message.payload.working_directory,
            )

            runner = JobRunner(
                config=self.config,
                client=self.client,
                job_id=job_id,
                job_payload=message.payload.model_dump(),
                cleanup_callback=self._cleanup_job,
                executor=executor,
            )
            self._active_jobs[job_id] = runner
            await runner.start()

        except Exception as e:
            logger.error(f"Failed to initialize job {job_id}: {e}")
            await self._report_job_failure(job_id, "failed")

    async def _report_job_failure(self, job_id: ULID, status: JobStatusUpdateStatus):
        """Helper to report failure for a job that couldn't be started."""
        try:
            payload_model = JobStatusUpdate(status=status)
            path = f"/jobs/{job_id}/status"
            body = payload_model.model_dump(mode="json")
            await self.client.post(path, json=body)
        except Exception as e:
            logger.error(f"Failed to report failure for job {job_id}: {e}")

    async def _handle_job_status(self, message: JobStatusMessage):
        """
        Handles a job status update (e.g., cancel).

        Args:
            message (JobStatusMessage): The job status message received.
        """
        if not message.job_id:
            return

        job_id = message.job_id
        status = message.payload.status

        if job_id in self._active_jobs:
            if status == "canceling":
                logger.info(f"Received cancellation request for {job_id}")
                asyncio.create_task(self._active_jobs[job_id].cancel())
            elif status in ["canceled", "failed"]:
                logger.info(f"Job {job_id} {status} by coordinator. Aborting execution.")
                asyncio.create_task(self._active_jobs[job_id].abort())
        else:
            logger.debug(f"Received status update for unknown job {job_id}")
            if status == "canceling":
                # We don't have this job, but the coordinator expects an ACK
                logger.info(f"Acking cancel request for unknown job {job_id}")
                await self._report_job_failure(job_id, "canceled")

    def _cleanup_job(self, job_id: ULID):
        """
        Callback to remove job from active registry.

        Args:
            job_id (ULID): The ID of the job to remove.
        """
        if job_id in self._active_jobs:
            del self._active_jobs[job_id]

"""
Entry point for the Camunda 8 job workers.

Connects to a locally running Camunda 8 cluster (started via `c8ctl cluster start`)
over the Orchestration Cluster REST API and starts the order-process job workers.
"""

import asyncio

from camunda_orchestration_sdk import CamundaAsyncClient
from workers import register_workers
from dotenv import load_dotenv
load_dotenv()


async def main() -> None:
    # Read the cluster address and OAuth credentials from the environment.
    # The async context manager closes the client when the program exits.
    async with CamundaAsyncClient() as client:
        print("Deployed processes:")
        for p in (await client.search_process_definitions()).items:
            print(f"  {p.process_definition_id}  v{p.version}")

        print("\nOpen message subscriptions:")
        for s in (await client.search_message_subscriptions()).items:
            print(f"  {s.message_name!r:25} {s.process_definition_id}  "
                f"element={s.element_id}  "
                f"state={s.message_subscription_state}")
        # Register the job types and their handler functions from workers.py.
        register_workers(client)

        print("Workers registered. Waiting for Camunda jobs...")

        # Keep the worker running so it can receive and process jobs.
        await client.run_workers()


if __name__ == "__main__":
    # Start the asyncio event loop when this file is run directly.
    asyncio.run(main())
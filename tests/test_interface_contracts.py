# Copyright 2025 The TransferQueue Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for fail-closed connection and typed KV states."""

import asyncio
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from transfer_queue import interface
from transfer_queue.exceptions import (
    TransferQueueConnectionError,
    TransferQueueObjectNotFoundError,
    TransferQueueObjectNotReadyError,
)


@pytest.fixture(autouse=True)
def restore_interface_globals():
    client = interface._TQ_CLIENT
    controller = interface._TQ_CONTROLLER
    storage = interface._TQ_STORAGE
    interface._TQ_CLIENT = None
    interface._TQ_CONTROLLER = None
    interface._TQ_STORAGE = None
    yield
    interface._TQ_CLIENT = client
    interface._TQ_CONTROLLER = controller
    interface._TQ_STORAGE = storage


def test_connect_requires_initialized_ray(monkeypatch):
    monkeypatch.setattr(interface.ray, "is_initialized", lambda: False)

    with pytest.raises(TransferQueueConnectionError, match="Ray is not initialized"):
        interface.connect()


def test_connect_does_not_create_missing_controller(monkeypatch):
    monkeypatch.setattr(interface.ray, "is_initialized", lambda: True)
    get_actor = MagicMock(side_effect=ValueError("missing"))
    monkeypatch.setattr(interface.ray, "get_actor", get_actor)

    with pytest.raises(TransferQueueConnectionError, match="does not exist.*never creates"):
        interface.connect()

    get_actor.assert_called_once_with("TransferQueueController", namespace="transfer_queue")


def test_connect_attaches_to_existing_controller(monkeypatch):
    controller = MagicMock()
    config_ref = object()
    controller.get_config.remote.return_value = config_ref
    config = SimpleNamespace()
    client = object()

    monkeypatch.setattr(interface.ray, "is_initialized", lambda: True)
    monkeypatch.setattr(interface.ray, "get_actor", lambda *args, **kwargs: controller)
    monkeypatch.setattr(interface.ray, "get", lambda ref: config if ref is config_ref else None)
    create_client = MagicMock(return_value=client)
    monkeypatch.setattr(interface, "_maybe_create_tq_client", create_client)

    assert interface.connect(timeout=0) is client
    assert interface._TQ_CONTROLLER is controller
    create_client.assert_called_once_with(config)


def test_connect_times_out_if_controller_is_not_configured(monkeypatch):
    controller = MagicMock()
    controller.get_config.remote.return_value = object()

    monkeypatch.setattr(interface.ray, "is_initialized", lambda: True)
    monkeypatch.setattr(interface.ray, "get_actor", lambda *args, **kwargs: controller)
    monkeypatch.setattr(interface.ray, "get", lambda ref: None)

    with pytest.raises(TransferQueueConnectionError, match="Timed out"):
        interface.connect(timeout=0)


def test_disconnect_closes_only_process_local_client(monkeypatch):
    client = MagicMock()
    controller = object()
    storage = object()
    interface._TQ_CLIENT = client
    interface._TQ_CONTROLLER = controller
    interface._TQ_STORAGE = storage
    kill = MagicMock()
    monkeypatch.setattr(interface.ray, "kill", kill)

    interface.disconnect()

    client.close.assert_called_once_with()
    assert interface._TQ_CLIENT is None
    assert interface._TQ_CONTROLLER is controller
    assert interface._TQ_STORAGE is storage
    kill.assert_not_called()


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_kv_get_raises_typed_not_found(monkeypatch, use_async):
    client = MagicMock()
    metadata = SimpleNamespace(size=0)
    client.kv_retrieve_meta.return_value = metadata

    async def retrieve_meta(**kwargs):
        return metadata

    client.async_kv_retrieve_meta = retrieve_meta
    monkeypatch.setattr(interface, "_maybe_create_tq_client", lambda: client)

    with pytest.raises(TransferQueueObjectNotFoundError):
        if use_async:
            asyncio.run(interface.async_kv_batch_get("missing", "artifacts"))
        else:
            interface.kv_batch_get("missing", "artifacts")


@pytest.mark.parametrize("use_async", [False, True], ids=["sync", "async"])
def test_kv_get_raises_typed_not_ready(monkeypatch, use_async):
    client = MagicMock()
    metadata = SimpleNamespace(size=1, is_ready=False)
    client.kv_retrieve_meta.return_value = metadata

    async def retrieve_meta(**kwargs):
        return metadata

    client.async_kv_retrieve_meta = retrieve_meta
    monkeypatch.setattr(interface, "_maybe_create_tq_client", lambda: client)

    with pytest.raises(TransferQueueObjectNotReadyError):
        if use_async:
            asyncio.run(interface.async_kv_batch_get("pending", "artifacts"))
        else:
            interface.kv_batch_get("pending", "artifacts")


def test_ray_store_backend_miss_raises_typed_not_found(monkeypatch):
    from transfer_queue.storage.clients import ray_storage_client

    client = object.__new__(ray_storage_client.RayStorageClient)
    client.storage_actor = MagicMock()
    refs = object()
    client.storage_actor.get_obj_ref.remote.return_value = refs
    monkeypatch.setattr(
        ray_storage_client.ray,
        "get",
        lambda value: [None] if value is refs else None,
    )

    with pytest.raises(TransferQueueObjectNotFoundError, match="missing"):
        client.get(["missing"])

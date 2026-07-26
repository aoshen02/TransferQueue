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

"""Public TransferQueue exceptions."""


class TransferQueueObjectNotFoundError(ValueError):
    """The requested object does not exist in metadata or backend storage."""


class TransferQueueObjectNotReadyError(ValueError):
    """The requested object exists but its selected fields are not ready."""


class TransferQueueConnectionError(RuntimeError):
    """TransferQueue could not attach to an existing controller."""

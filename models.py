from dataclasses import dataclass
from asyncio import Future
from typing import Dict, Any

@dataclass
class RequestCommand:
    parameters: Dict[str, Any]
    response_future: Future
    request_id: str

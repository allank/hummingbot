import base64
from typing import Any, Dict

from hummingbot.core.web_assistant.auth import AuthBase
from hummingbot.core.web_assistant.connections.data_types import RESTRequest, WSRequest


class LunoAuth(AuthBase):
    """
    Auth class for Luno API
    """

    def __init__(self, api_key: str, secret_key: str):
        self.api_key = api_key
        self.secret_key = secret_key

    async def rest_authenticate(self, request: RESTRequest) -> RESTRequest:
        """
        Adds the Authorization header to the request.
        """
        headers = {}
        if request.headers is not None:
            headers.update(request.headers)

        auth_str = f"{self.api_key}:{self.secret_key}"
        auth_header = {
            "Authorization": f"Basic {base64.b64encode(auth_str.encode('utf-8')).decode('utf-8')}"
        }
        headers.update(auth_header)
        request.headers = headers
        return request

    async def ws_authenticate(self, request: WSRequest) -> WSRequest:
        """
        This method is intended to configure auth headers for websocket requests.
        Luno does not use this method of authentication.
        """
        return request

from http_client import request_json


class StorageClient:
    def __init__(self, directory_url):
        self.directory_url = directory_url.rstrip("/")

    def insert(self, key, value):
        status, payload = request_json(
            "POST",
            self.directory_url + "/insert",
            {"key": key, "value": value},
        )
        self._raise_on_error(status, payload)
        return payload

    def delete(self, key):
        status, payload = request_json(
            "POST",
            self.directory_url + "/delete",
            {"key": key},
        )
        self._raise_on_error(status, payload)
        return payload

    def search(self, key):
        status, payload = request_json(
            "GET",
            self.directory_url + "/search?key=" + str(key),
        )
        if status == 404:
            return None
        self._raise_on_error(status, payload)
        return payload

    def range(self, start_key, end_key):
        status, payload = request_json(
            "GET",
            self.directory_url + "/range?start=" + str(start_key) + "&end=" + str(end_key),
        )
        self._raise_on_error(status, payload)
        return payload

    def status(self):
        status, payload = request_json("GET", self.directory_url + "/status")
        self._raise_on_error(status, payload)
        return payload

    def _raise_on_error(self, status, payload):
        if status >= 400:
            raise RuntimeError(payload.get("error", "request failed"))

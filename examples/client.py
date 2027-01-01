"""Uso: APIFY_TOKEN=... python examples/client.py"""

import json
import os
import urllib.request


def run_actor(name: str, data: dict) -> list[dict]:
    request = urllib.request.Request(
        f"https://api.apify.com/v2/acts/wallandavid~{name}/run-sync-get-dataset-items",
        data=json.dumps(data).encode(),
        headers={
            "Authorization": f"Bearer {os.environ['APIFY_TOKEN']}",
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(request, timeout=300) as response:
        return json.load(response)


if __name__ == "__main__":
    for company in run_actor("brazil-cnpj-pj-lookup", {"cnpjs": ["00.000.000/0001-91"]}):
        print(company)

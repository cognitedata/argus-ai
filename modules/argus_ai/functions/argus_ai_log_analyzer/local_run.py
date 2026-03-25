import os
from typing import Any, Dict
import tracemalloc

from cognite.client import ClientConfig, CogniteClient
from cognite.client.credentials import OAuthClientCredentials

from dotenv import find_dotenv, load_dotenv

from handler import handle

load_dotenv(find_dotenv())
load_dotenv(find_dotenv(usecwd=True))


def get_client() -> tuple[CogniteClient, ClientConfig]:
    creds = OAuthClientCredentials(
        token_url=os.getenv("IDP_TOKEN_URL"),
        client_id=os.getenv("IDP_CLIENT_ID"),
        client_secret=os.getenv("IDP_CLIENT_SECRET"),
        scopes=os.getenv("IDP_SCOPES"),
        audience=os.getenv("IDP_AUDIENCE"),
    )
    cnf = ClientConfig(
        client_name="argus_ai_local_run",
        project=os.getenv("CDF_PROJECT"),
        base_url=f"https://{os.getenv('CDF_CLUSTER')}",
        credentials=creds,
    )
    client = CogniteClient(cnf)
    res = client.time_series.list(limit=1)
    if len(res) == 1:
        print(f"\nConnected to {client.config.project.upper()}")
    return client, cnf


data: Dict[str, Any] = {
    "agent_external_id": os.environ["ANALYZER_AGENT_EXTERNAL_ID"],
    "schema_space": os.environ["ANALYZER_SCHEMA_SPACE"],
    "source_space": os.environ["ANALYZER_SOURCE_SPACE"],
    "target_space": os.environ["ANALYZER_TARGET_SPACE"],
    "extraction_pipeline_eid": os.environ["ANALYZER_EXTRACTION_PIPELINE_EID"],
    "max_chunks": int(os.getenv("ANALYZER_MAX_CHUNKS", "-1")),
}



if __name__ == "__main__":
    tracemalloc.start()

    client, cnf = get_client()
    result = handle(data=data, client=client)
    print("\nResult:", result)

    print(
        "\nPeak memory:",
        round(tracemalloc.get_traced_memory()[1] / 1e9, 2),
        "GB",
    )
    tracemalloc.stop()

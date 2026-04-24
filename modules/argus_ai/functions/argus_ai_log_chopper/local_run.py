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

# NOTE:
# Invocation mode is determined by which keys are present:
#   - Neither "source_file_name" nor "source_file_external_id" → scan-space mode:
#     discovers and processes all changed log{YYYYMMDD}.txt files in source_space.
#     Use "max_files" to limit how many are processed per run (omit for no limit).
#   - "source_file_external_id" or "source_file_name" → direct mode: single file only.
#   - "items" → batch mode: list of CogniteFile node references from a workflow trigger, 
#     triggered when a CDF workflow calls the function directly
# END NOTE

data: Dict[str, Any] = {
    # "source_file_name": "log202603ss27.txt", 
    "source_space": "argus_ai_PI-EXT-PIPELINE-PREPROD",
    "schema_space": "argus_ai_schema_space",
    "max_files": None,
    "raw_database": "log_processor",
    "raw_table": "state",
    "target_space": "argus_ai_node_space",
    "default_pipeline_eid": "PI-EXT-PIPELINE-PREPROD",
}



if __name__ == "__main__":
    tracemalloc.start()

    client, cnf = get_client()
    result = handle(data=data, client=client)
    print(f"\nResult: {result}")

    print(
        "\nPeak memory:",
        round(tracemalloc.get_traced_memory()[1] / 1e9, 2),
        "GB",
    )
    tracemalloc.stop()

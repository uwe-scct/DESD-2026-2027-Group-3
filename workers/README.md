# Python worker

Job workers for the order-process example, built on `camunda-orchestration-sdk`. **Officially supported, production-ready.**

See the [parent README](../README.md) for the full walkthrough (starting the local cluster, deploying and starting the process instance from Camunda Modeler). This README only covers the Python-specific setup.

Full step-by-step guide: [docs.camunda.io/docs/guides/getting-started-example](https://docs.camunda.io/docs/guides/getting-started-example/) (Python/C# additions pending merge in [camunda/camunda-docs#9403](https://github.com/camunda/camunda-docs/pull/9403); the URL is stable).

## Prerequisites

- Python 3.10+
- pip

## Run

```bash
cd python
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
python main.py
```

Stop with Ctrl+C.

## Test

```bash
cd python
source .venv/bin/activate
pip install -r requirements-test.txt
pytest
```

`camunda-orchestration-sdk` has no ephemeral-engine test harness yet (unlike java/nodejs's `camunda-process-test`), so `test_workers.py` drives the real REST API — it requires a running local cluster (`c8ctl cluster start`) before you run `pytest`.


integrating python for service tasks - Zac
what i did 
- Pull from github DESD-2026-2027-Groupe-3 
- Creted worker folder
- Copied in main.py, README.md, requirements.txt, workers.py from Class Example.zip Python Folder, created .env to store API keys, .gitignore for keeping API keys (.env) locakky.
- Creted Zac_branch
- created venv in workers folder, installed the package from requirements.txt
- Commented out 3 workers in workers.py
- Adapted process_payment function to Publish_listing
- Got the API key (Orchestration Cluster API)
- REST_ADDRESS key missing, created using formula found online 'CAMUNDA_REST_ADDRESS=https://${REGION_ID}.api.camunda.io/${CLUSTER_ID}/v2'

Testing
- Tested main.py with API keys put in 
- main.py ran successfully, message below.
```
python main.py
2026-11-29 02:08:37.255 +00:00 | INFO     | camunda_orchestration_sdk.runtime.logging:info:78 - Using execution strategy: async
2026-11-29 02:08:37.255 +00:00 | INFO     | camunda_orchestration_sdk.runtime.logging:info:78 - Worker started
Workers registered. Waiting for Camunda jobs...
2026-11-29 02:08:37.255 +00:00 | DEBUG    | camunda_orchestration_sdk.runtime.logging:debug:75 - Polling for jobs of type publish-listing (capacity: 5 | request_timeout: 0)...
```
- Created Publish-Listing-testing to test the process
- can't start instances from Web Modeler
- Deploying works, Publish-Listing-testing deployed to UWE Frenchay 2026 (dev) with 0 problems.
- Deploy & run is blocked: "You do not have permission to run process instances. To request permission, contact your organization owner."
- Might have to email Dilshan


integrating python for service tasks - Zac
What I did (3/12/26)
- added delete_listing worker which mark the item as delete, without removing the actual item for tracebility. 


integrating python for service tasks - Zac
What I did (3/12/26)
- added validate_product worker which reads thee form answers (productName, price, stockQuality, etc) and chekc with the rules
    - Every required field must be filled in.
    - Price must be a number above 0.
    - Stock must be a whole number, 0 or more.
    - Category and unit must be values the marketplace accepts.
    - "Available until" can't be before "Available from".
    - Best-before must be after the harvest date, and not already passed.
And collect every problems it can find into a list.
If there is not problem isValid: true
If there is a problem isValid: flase and validationErros: the list of problmes.

integrating python for service tasks - Zac
What I did (4/12/26)
- Job Type names changed and checked to be consistent with the diagram.
- added calculate_refund_quantity
Testing
- Tested on its own with a small test diagram (start → service task `CalculateRefundQuantity` → end), deployed and run from Web Modeler.
- Run variables: `{"productId": "001", "orderId": "001", "removedQuantity": 1}`
- Result: `refundAmount = 200` (pence), `recipient = "Alice"`. Process completed.
- Missing `orderId` raises an error and creates an incident in Operate.
- Full refund loop test (inside "Process refund for each affected order") to follow once the delete-path workers are merged.

integrating python for service tasks - Zac
What I did (5/12/26)
Fix non-organic Add path end to end

- producer-send-add: build product from Add forms, price to pence, send gateway variables
- add marketplace-send-add-status worker (taskCompletionStatus to producer)
- publish_listing: save full product and add to producer's list
- rename validate-product to g3-validate-product (clash with another group's worker)
- fix f-strings 


TESTING 
{"producerId": "P1"}
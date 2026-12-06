import asyncio
import uuid
from datetime import date, datetime

from camunda_orchestration_sdk import (
    CamundaAsyncClient,
    ConnectedJobContext,
    JobError,
    MessagePublicationRequest,
    MessagePublicationRequestVariables,
    WorkerConfig,
)


# Fake store, pending database(if wer are using it?).
PRODUCTS = {}
# Fake data for customer orders.
ORDER_CUSTOMERS = {"001": "Alice", "002": "Bob"}
# Fake data for producer deductions. (Refunds taken off each product's producer at the next weekly payment (in pence).)
PRODUCER_DEDUCTIONS = {}
#TEST
PRODUCTS = {"001": {"name":"Plain Flour", "description":"Bristol's award winning plain flour!", "price": 200,
                     "quantity": 10, "availabilityStart":"01/12/2026", "availabilityEnd": "01/01/2027",
                       "status": "LIVE", "category":"bakery", "unit": "kg", "farmOrigin": "UWE",
                         "farmPostcode": "XXXX XXX", "harvestDate": "01/01/2026", "bestBefore":"01/01/2027", 
                         "allergens" : {"peanut": False},
                         "organicProduction": "yes",
                         "organicCertification": {"certifyingBody": "soil-association", "certificationNumber": "AA12B", "methods": "No weed killer used."}}}
# Fake data for order contents
ORDERS = {"001": {"001": 2, "002": 1}, "002":{"002":1}} #ORDERS[orderID] = [item1, item2, item2, item3, .....]
TRANSACTIONS = {} #TRANSACTIONS[transactionId] = {"sender": "....", "recipient": "....", "quantity", "datetime": "ddmmyyyy - hh:mm"}
PRODUCERS = {"P1":["001"]}

# ---------------------------------------------------------------------------
# Dummy data for the Bristol Farm Marketplace workers.
# Paste over the existing data stores at the top of the worker file.
#
# Conventions (match the worker code):
#   - IDs are zero-padded strings: products "001", orders "101", producers "P1"
#   - Prices and money amounts are in pence (int)
#   - Dates are ISO 8601 strings ("YYYY-MM-DD"), date-times include an offset
#   - Units must be in ALLOWED_UNITS ("kg", "each")
#   - Categories must be in ALLOWED_CATEGORIES
#   - Status is one of: "LIVE", "PENDING", "ARCHIVED", "DELETED"
# ---------------------------------------------------------------------------

def _no_cert():
    return {"certifyingBody": None, "certificationNumber": None, "methods": None}


# Product catalogue: PRODUCTS[productId] = {...}
PRODUCTS = {
    "001": {
        "name": "Plain Flour",
        "description": "Stoneground plain flour from heritage wheat.",
        "price": 200,
        "quantity": 40,
        "availabilityStart": "2026-12-01",
        "availabilityEnd": "2027-03-31",
        "status": "LIVE",
        "category": "bakery",
        "unit": "kg",
        "farmOrigin": "Frenchay Mill",
        "farmPostcode": "BS16 1QY",
        "harvestDate": "2026-08-20",
        "bestBefore": "2027-06-30",
        "allergens": {"peanut": []},
        "organicProduction": "yes",
        "organicCertification": {
            "certifyingBody": "soil-association",
            "certificationNumber": "SA-10231",
            "methods": "No synthetic pesticides; crop rotation with clover.",
        },
        "tags": ["organic"],
    },
    "002": {
        "name": "Free-Range Eggs (6)",
        "description": "Half a dozen large eggs from pasture-raised hens.",
        "price": 280,
        "quantity": 60,
        "availabilityStart": "2026-11-01",
        "availabilityEnd": "2027-10-31",
        "status": "LIVE",
        "category": "dairy",
        "unit": "each",
        "farmOrigin": "Hill Top Farm",
        "farmPostcode": "BS40 5RE",
        "harvestDate": "2026-12-04",
        "bestBefore": "2026-12-28",
        "allergens": {"peanut": []},
        "organicProduction": "no",
        "organicCertification": _no_cert(),
    },
    "003": {
        "name": "Bramley Apples",
        "description": "Sharp cooking apples, ideal for crumbles and sauces.",
        "price": 320,
        "quantity": 25,
        "availabilityStart": "2026-09-15",
        "availabilityEnd": "2027-01-31",
        "status": "LIVE",
        "category": "fruit",
        "unit": "kg",
        "farmOrigin": "Orchard Lane Farm",
        "farmPostcode": "BS48 3PL",
        "harvestDate": "2026-10-02",
        "bestBefore": "2027-01-15",
        "allergens": {"peanut": []},
        "organicProduction": "yes",
        "organicCertification": {
            "certifyingBody": "organic-farmers-growers",
            "certificationNumber": "OFG-55870",
            "methods": "Hand-picked; no chemical thinning.",
        },
        "tags": ["organic"],
    },
    "004": {
        "name": "Mature Cheddar",
        "description": "Cave-aged cheddar, matured for 12 months.",
        "price": 450,
        "quantity": 15,
        "availabilityStart": "2026-10-01",
        "availabilityEnd": "2027-04-30",
        "status": "LIVE",
        "category": "dairy",
        "unit": "each",
        "farmOrigin": "Mendip Dairy",
        "farmPostcode": "BS27 3QF",
        "harvestDate": None,
        "bestBefore": "2027-03-01",
        "allergens": {"peanut": []},
        "organicProduction": "no",
        "organicCertification": _no_cert(),
    },
    "005": {
        "name": "Peanut & Honey Granola",
        "description": "Small-batch granola with roasted peanuts and local honey.",
        "price": 550,
        "quantity": 20,
        "availabilityStart": "2026-11-15",
        "availabilityEnd": "2027-05-15",
        "status": "LIVE",
        "category": "bakery",
        "unit": "each",
        "farmOrigin": "Mendip Dairy",
        "farmPostcode": "BS27 3QF",
        "harvestDate": None,
        "bestBefore": "2027-04-01",
        "allergens": {"peanut": True},
        "organicProduction": "no",
        "organicCertification": _no_cert(),
    },
    "006": {
        "name": "Strawberry Jam",
        "description": "Summer strawberries, slow-cooked in small batches.",
        "price": 375,
        "quantity": 30,
        "availabilityStart": "2026-07-01",
        "availabilityEnd": "2027-06-30",
        "status": "LIVE",
        "category": "preserves",
        "unit": "each",
        "farmOrigin": "Orchard Lane Farm",
        "farmPostcode": "BS48 3PL",
        "harvestDate": "2026-06-25",
        "bestBefore": "2027-12-31",
        "allergens": {"peanut": []},
        "organicProduction": "no",
        "organicCertification": _no_cert(),
    },
    "007": {
        "name": "Butternut Squash",
        "description": "Sweet, dense squash for roasting and soups.",
        "price": 150,
        "quantity": 0,
        "availabilityStart": "2026-09-01",
        "availabilityEnd": "2026-11-30",
        "status": "ARCHIVED",
        "category": "seasonal",
        "unit": "each",
        "farmOrigin": "Hill Top Farm",
        "farmPostcode": "BS40 5RE",
        "harvestDate": "2026-09-10",
        "bestBefore": "2026-12-20",
        "allergens": {"peanut": False},
        "organicProduction": "no",
        "organicCertification": _no_cert(),
    },
    "008": {
        "name": "Rainbow Carrots",
        "description": "Purple, yellow and orange carrots, washed and bunched.",
        "price": 180,
        "quantity": 0,
        "availabilityStart": "2026-08-01",
        "availabilityEnd": "2026-12-31",
        "status": "DELETED",
        "category": "vegetables",
        "unit": "kg",
        "farmOrigin": "Hill Top Farm",
        "farmPostcode": "BS40 5RE",
        "harvestDate": "2026-11-20",
        "bestBefore": "2026-12-10",
        "allergens": {"peanut": []},
        "organicProduction": "no",
        "organicCertification": _no_cert(),
    },
    "009": {
        "name": "Sourdough Loaf",
        "description": "Naturally leavened white sourdough, baked daily.",
        "price": 400,
        "quantity": 12,
        "availabilityStart": "2026-12-08",
        "availabilityEnd": "2027-12-31",
        "status": "PENDING",
        "category": "bakery",
        "unit": "each",
        "farmOrigin": "Frenchay Mill",
        "farmPostcode": "BS16 1QY",
        "harvestDate": "2026-12-01",
        "bestBefore": "2026-12-12",
        "allergens": {"peanut": []},
        "organicProduction": "yes",
        "organicCertification": {
            "certifyingBody": "soil-association",
            "certificationNumber": "SA-10231",
            "methods": "Made with our own organic flour.",
        },
    },
}

# Which products each producer owns: PRODUCERS[producerId] = [productId, ...]
PRODUCERS = {
    "P1": ["001", "009"],              # Frenchay Mill
    "P2": ["002", "007", "008"],       # Hill Top Farm
    "P3": ["003", "006"],              # Orchard Lane Farm
    "P4": ["004", "005"],              # Mendip Dairy
}

# Order contents: ORDERS[orderId] = {productId: quantity}
# Only LIVE products appear; "008" was removed from orders when it was deleted.
ORDERS = {
    "101": {"001": 2, "002": 1},
    "102": {"002": 2, "003": 1, "006": 1},
    "103": {"004": 1},
    "104": {"001": 1, "005": 2, "006": 3},
    "105": {"003": 2},
}

# Customer for each order: ORDER_CUSTOMERS[orderId] = name
ORDER_CUSTOMERS = {
    "101": "Alice",
    "102": "Bob",
    "103": "Charlie",
    "104": "Dana",
    "105": "Alice",
}

# Payments already made: TRANSACTIONS[transactionId] = {...}
# These are refunds for product "008" (2 kg in order 101, 1 kg in order 102 at 180p).
TRANSACTIONS = {
    1: {
        "sender": "BRISTOL FARM MARKETPLACE",
        "client": "Alice",
        "quantity": 360,
        "datetime": "2026-12-03T10:15:00+00:00",
    },
    2: {
        "sender": "BRISTOL FARM MARKETPLACE",
        "client": "Bob",
        "quantity": 180,
        "datetime": "2026-12-03T10:15:05+00:00",
    },
}

# Refunds to take off each product's producer at the next weekly payment (pence).
PRODUCER_DEDUCTIONS = {
    "008": 540,   # matches transactions 1 + 2 above
}


#-------------PRODUCER---------------------------------------------------
#-------------MESSAGING TASKS--------------------------------------------
async def send_delete_product(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()

    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="deleteProduct",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables = MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "deletedProductOrderFulfillment": v["deletedProductOrderFulfillment"].lower(),
                "itemChange": "deleted"
            })
        )
    )
    job.log.info(f"[PRODUCER] sent {v['productId']} for deletion, with orders to be fulfilled = {v['deletedProductOrderFulfillment']} ")
    return {"productId": v['productId'],
            "status": "success"}

async def send_request_products(job: ConnectedJobContext) -> dict[str, object]:
    v=job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="requestProducts",
            correlation_key=v["producerId"],
            time_to_live=30_000,
            variables = MessagePublicationRequestVariables.from_dict({
                "producerId":v["producerId"]
            })
        )
    )
    job.log.info(f"[PRODUCER] sent request for inventory")
    return {"producerId": v["producerId"]}

async def send_update_inventory_request(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    selectedProduct = v["selectedProduct"]
    is_organic = v.get("isOrganic") is True
    if is_organic:
        organic_production = "yes"
    else:
        organic_production = "no"

    await job.client.publish_message(
        data = MessagePublicationRequest(
            name = "requestInventoryUpdate",
            correlation_key=v['producerId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": selectedProduct['productId'],
                "selectedProduct": selectedProduct,
                "isOrganic": is_organic,
                "producerId": v["producerId"],
                "itemChange": "updated"
            })
        )
    )
    job.log.info(f"[PRODUCER] sent request to update details for product ({selectedProduct['productId']})")
    return {"productId": selectedProduct['productId'], "selectedProduct": selectedProduct}

async def send_add_inventory_request(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    #producer put in Pounds > change to pense
    price_pence = int(round(v["price"] * 100))
    
    ticked_allergens = v.get("allergens")
    if ticked_allergens is None:
        ticked_allergens = []
    allergens = {"peanut": "peanut" in ticked_allergens}

    # The organic tick box gives True or False. missing > treat it as False.
    is_organic = v.get("isOrganic") is True
    if is_organic:
        organic_production = "yes"
    else:
        organic_production = "no"

    selectedProduct = {
        "name": v["productName"],
        "description": v["productDescription"],
        "price": price_pence,
        "quantity": v["stockQuantity"],
        "availabilityStart": v["availableFrom"],
        "availabilityEnd": v["availableTo"],
        "status": "PENDING", 
        "category": v["productCategory"],
        "unit": v["unit"],
        "farmOrigin": v["farmOrigin"],
        "farmPostcode": v["farmPostcode"],
        "harvestDate": v.get("harvestDate"), 
        "bestBefore": v.get("bestBeforeDate"),
        "allergens": allergens,
        "organicProduction": organic_production,
        "organicCertification": {
            "certifyingBody": v.get("certifyingBody"),
            "certificationNumber": v.get("certificateNumber"),
            "methods": v.get("organicProductionDetails"),
        },
    }
    
    id = f"{max((int(k) for k in PRODUCTS), default=0) + 1:03d}"
    PRODUCTS[id] = {"status": "PENDING"}
    selectedProduct['productId'] = id
    
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="requestInventoryAddition",
            correlation_key=v['producerId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": selectedProduct['productId'],
                "selectedProduct": selectedProduct,
                "isOrganic": is_organic,
                "OrdersAffected": False,
                "itemChange": "added",
                "producerId": v['producerId'],
            })
        )
    )
    job.log.info(f"[PRODUCER] sent request to add new product ({selectedProduct['productId']}), organic={is_organic}")
    return {"productId": selectedProduct['productId'], "selectedProduct": selectedProduct}

async def send_organic_certification_proof(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data = MessagePublicationRequest(
            name = "sendOrganicCertificationProof",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "certificateExpiryDate": v["certificateExpiryDate"],
                "certificationProof": v["certificationProof"],
            })
        )
    )
    job.log.info(f"[PRODUCER] sent organic certifications for product ({v['productId']})")
    return {"productId": v['productId'], "certificateExpiryDate": v["certificateExpiryDate"], "certificationProof": v["certificationProof"]}

#-------------MARKETPLACE------------------------------------------------
#-------------MESSAGING TASKS--------------------------------------------
async def send_product_deleted(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="taskCompletionStatus",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "task": "item deletion",
                "status": "success"
            })
        )
    )
    job.log.info(f"[MARKETPLACE] sent {v['productId']} completion status to [PRODUCER]")
    return {"productId": v['productId'],
            "status": "success"}

async def send_product_added(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    # tell the producer the new item is live > producer process can finish
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="taskCompletionStatus",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "task": "item addition",
                "status": "success"
            })
        )
    )
    job.log.info(f"[MARKETPLACE] sent {v['productId']} addition status to [PRODUCER]")
    return {"productId": v['productId'],
            "status": "success"}

async def send_product_updated(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data = MessagePublicationRequest(
            name = "taskCompletionStatus",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "task": "item update",
                "status": "success"
            })
        )
    )

async def send_request_refund_to_customer(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="requestRefundToCustomer",
            correlation_key=v["orderId"],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "recipient": ORDER_CUSTOMERS[v["orderId"]],
                    "refundAmount": v["refundAmount"],
                    "orderId": v["orderId"]

                }
            )
        )
    )
    job.log.info(f"[MARKETPLACE] sent refund request for Customer {ORDER_CUSTOMERS[v['orderId']]} of quantity £{v['refundAmount']/100:.2f}")

async def send_customer_refund_notification(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="sendCustomerRefundConfirmation",
            correlation_key=v["orderId"],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "recipient": v["recipient"],
                    "transactionId": v["transactionId"],
                    "transactionTime": v["transactionTime"],
                    "transactionStatus": v["transactionStatus"],
                }
            )
        )
    )

async def send_marketplace_producer_products(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    producer_products = list(PRODUCERS.get(v["producerId"]))
    output_list = []
    for product in producer_products:
        product_entry = PRODUCTS[product]
        if product_entry["status"].lower()!="deleted":
            output_list.append({
                "productId": product,
                "name": product_entry["name"],
                "description": product_entry["description"],
                "price": product_entry["price"],
                "quantity": product_entry["quantity"],
                "availabilityStart": product_entry["availabilityStart"],
                "availabilityEnd": product_entry["availabilityEnd"],
                "status": product_entry["status"],
                "category": product_entry["category"],
                "unit": product_entry["unit"],
                "farmOrigin": product_entry["farmOrigin"],
                "farmPostcode": product_entry["farmPostcode"],
                "harvestDate": product_entry["harvestDate"],
                "bestBefore": product_entry["bestBefore"],
                "allergens": product_entry["allergens"],
                "organicProduction": product_entry["organicProduction"],
                "organicCertification": product_entry["organicCertification"]
            })
    print(output_list)
    await job.client.publish_message(
            data=MessagePublicationRequest(
                name="receiveProducts",
                correlation_key=v["producerId"],
                time_to_live=30_000,
                variables=MessagePublicationRequestVariables.from_dict({
                    "products": output_list
                })
            )
        )
    job.log.info("[MARKETPLACE] sent product list to [PRODUCER]")
    return {"producerId": v["producerId"]}

async def send_request_organic_proof(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data = MessagePublicationRequest(
            name = "requestOrganicCertificate",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId']
            })
        )
    )
    job.log.info(f"[MARKETPLACE] sent request for organic certification proof for product ({v['productId']})")
    return {"productId": v['productId']}

IGNORED_FIELDS = {"status", "productId", "tags"}

async def send_processing_confirmation(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    selected = v["selectedProduct"]
    previous = v["previousProduct"]
    product_id = v["productId"]
    differences= []
    #check for chanhes in product
    for key in sorted(set(previous)|(set(selected))):
        if key in IGNORED_FIELDS:
            continue
        old_value = previous.get(key)
        new_value = selected.get(key)
        if old_value != new_value:
            differences.append({"field": key, "old": old_value, "new": new_value})

    order_ids=[]
    
    for order in ORDERS.keys():
        if product_id in ORDERS[order].keys():
            order_ids.append(order)

    await job.client.publish_message(
        data = MessagePublicationRequest(
            name = "sendProcessingConfirmation",
            correlation_key=v['producerId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId']
            })
        )
    )
    job.log.info(f"[MARKETPLACE] sent processing confirmation for product ({v['productId']})")
    return {"productId":v['productId'], "differences": differences, "orderIds":order_ids}

async def send_request_organic_verification(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data = MessagePublicationRequest(
            name = "sendOrganicVerification",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "certificateExpiryDate": v["certificateExpiryDate"],
                "certificationProof": v["certificationProof"]
            })
        )
    )
    job.log.info(f"[MARKETPLACE] sent product ({v['productId']}) details for verification")
    return {"productId": v['productId'], "certificateExpiryDate": v["certificateExpiryDate"], "certificationProof": v["certificationProof"]}

async def send_verification_results(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="sendOrganicStatus",
            correlation_key=v['productId'],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "certificateExpiryDate": v["certificateExpiryDate"],
                "certificationProof": v["certificationProof"],
                "certificationStatus": v["certificationStatus"]
            })
        )
    )
    job.log.info(f"[MARKETPLACE] sent product ({v['productId']}) organic verification status to [PRODUCER]")
    return {"productId": v['productId'],"certificateExpiryDate": v["certificateExpiryDate"],"certificationProof": v["certificationProof"],"certificationStatus": v["certificationStatus"]}

async def send_order_update_information(job: ConnectedJobContext) ->dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data = MessagePublicationRequest(
            name="sendOrderUpdate",
            correlation_key=v["orderId"],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "orderId": v['orderId'],
                "userId": ORDER_CUSTOMERS[v['orderId']],
                "differences": v['differences'],
                "selectedProduct": v["selectedProduct"]
            })
        )
    )
    job.log.info("[MARKETPLACE] sent product changes to customer")

#-------------SERVICE TASKS----------------------------------------------
async def publish_listing(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    product_id = variables.get("productId")
    product = variables.get("selectedProduct")
    producer_id = variables.get("producerId")

    # Reject the job if no product ID or product details were supplied.
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")
    if not isinstance(product, dict):
        raise ValueError("selectedProduct must be supplied")

    # save the full product and make it live (works for add and update)
    PRODUCTS[product_id] = product
    product["status"] = "LIVE"


    # new item > add it to the producer's list. update path has no producerId > skip
    if producer_id in PRODUCERS:
        if product_id not in PRODUCERS[producer_id]:
            PRODUCERS[producer_id].append(product_id)
    elif producer_id:
        PRODUCERS[producer_id] = [product_id]

    # Short delay to simulate the time taken to publish a listing without blocking other workers.
    await asyncio.sleep(1)

    job.log.info(f"Listing LIVE for {product_id} ({product.get('name')})")

    # Return the variables that the BPMN process needs after publishing.
    return {
        "productId": product_id,
        "listingStatus": "LIVE",
    }
     
async def delete_listing(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    product_id = variables.get("productId")

    # Reject the job if no product ID was supplied.
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")

    # Mark the item/product as deleted, keep the record for traceability.
    product = PRODUCTS.get(product_id, {})
    product["status"] = "DELETED"
    PRODUCTS[product_id] = product

    # Short delay to simulate the time taken to delete a listing without blocking other workers.
    await asyncio.sleep(1)

    job.log.info(f"Listing DELETED for {product_id}")

    # Return the variables that the BPMN process needs after deleting.
    return {
        "productId": product_id,
        "listingStatus": "DELETED",
    }

ARCHIVED_LISTINGS: dict[str, list] = {}

async def archive_listing(job: ConnectedJobContext) -> dict[str, object]:
    variables = job.variables.to_dict()
    product_id = variables.get("productId")

    # ensure a product ID is passed
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")

    # check product ID exists
    product = PRODUCTS.get(product_id)
    if product is None:
        raise ValueError(f"product {product_id} does not exist, cannot archive it")

    # add product to archived listings
    archived_copy = dict(product)
    archived_copy["archivedAt"] = datetime.now().strftime("%d/%m/%Y %H:%M")

    if product_id not in ARCHIVED_LISTINGS:
        ARCHIVED_LISTINGS[product_id] = []

    ARCHIVED_LISTINGS[product_id].append(archived_copy)

    # change status to archived in PRODUCTS
    product["status"] = "ARCHIVED"

    await asyncio.sleep(1)

    # log info
    job.log.info(f"Listing ARCHIVED and hidden for {product_id} ({product.get('name')}), "
                 f"{len(ARCHIVED_LISTINGS[product_id])} archived version(s) kept")

    # return variabled for BPMN
    return {
        "productId": product_id,
        "listingStatus": "ARCHIVED",
    }

REQUIRED_FIELDS = [
    "productName", "productDescription", "price", "stockQuantity",
    "productCategory", "unit", "availableFrom", "availableTo",
    "farmOrigin", "farmPostcode",
]
ALLOWED_CATEGORIES = ["fruit", "vegetables", "dairy", "bakery", "seasonal", "preserves"]
ALLOWED_UNITS = ["kg", "each"]

async def validate_product(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    errors = []

    # 1. Every required field must be filled in.
    for field in REQUIRED_FIELDS:
        value = variables.get(field)
        if value is None or str(value).strip() == "":
            errors.append(f"{field} is required")

    # 2. Price must be a number above 0.
    price = variables.get("price")
    if price is not None and (not isinstance(price, (int, float)) or price <= 0):
        errors.append("price must be more than 0")

    # 3. Stock must be a whole number, 0 or more.
    stock = variables.get("stockQuantity")
    if stock is not None and (not isinstance(stock, (int, float)) or stock < 0 or stock != int(stock)):
        errors.append("stockQuantity must be a whole number, 0 or more")

    # 4. Category and unit must be values the marketplace accepts.
    category = variables.get("productCategory")
    if category and category not in ALLOWED_CATEGORIES:
        errors.append("productCategory must be one of: " + ", ".join(ALLOWED_CATEGORIES))

    unit = variables.get("unit")
    if unit and unit not in ALLOWED_UNITS:
        errors.append("unit must be one of: " + ", ".join(ALLOWED_UNITS))

    # 5. "Available until" can't be before "Available from".
    available_from = variables.get("availableFrom")
    available_to = variables.get("availableTo")
    if available_from and available_to and date.fromisoformat(available_to) < date.fromisoformat(available_from):
        errors.append("availableTo must not be before availableFrom")

    # 6. Best-before must be after the harvest date, and not already passed.
    harvest = variables.get("harvestDate")
    best_before = variables.get("bestBeforeDate")
    if harvest and best_before and date.fromisoformat(best_before) <= date.fromisoformat(harvest):
        errors.append("bestBeforeDate must be after harvestDate")
    if best_before and date.fromisoformat(best_before) < date.today():
        errors.append("bestBeforeDate is already in the past")

    is_valid = len(errors) == 0
    job.log.info(f"Validation for {variables.get('productName')}: valid={is_valid}, errors={errors}")

    # Return the result for the "Details valid?" gateway, and the reasons for the producer.
    return {
        "isValid": is_valid,
        "validationErrors": errors,
    }

async def calculate_refund_quantity(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    product_id = variables.get("productId")
    order_id = variables.get("orderId")
    removed_quantity = variables.get("productQuantity")
    # Reject the job if no product ID or order ID was supplied.
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")
    if not isinstance(order_id, str) or not order_id.strip():
        raise ValueError("orderId must be a non-empty string")

    # Look up the product price in pence.
    product = PRODUCTS.get(product_id, {})
    price_pence = product.get("price", 0)

    # Refund for this order = number of items removed x price.
    refund_pence = removed_quantity * price_pence

    # Take the refund off the producer's next weekly payment.
    PRODUCER_DEDUCTIONS[product_id] = PRODUCER_DEDUCTIONS.get(product_id, 0) + refund_pence

    # Short delay to simulate the calculation without blocking other workers.
    await asyncio.sleep(1)

    job.log.info(f"Refund for order {order_id}: {removed_quantity} x {price_pence}p = {refund_pence}p")

    # Return what the payment step needs.
    return {
        "orderId": order_id,
        "refundAmount": refund_pence,
        "recipient": ORDER_CUSTOMERS.get(order_id, "unknown customer"),
        "productId": product_id
    }

async def add_organic_tag(job: ConnectedJobContext) -> dict[str, object]:
    # read the process variables
    variables = job.variables.to_dict()
    product_id = variables.get("productId")
    #validate the input
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")
    
    # tag the product
    product = PRODUCTS.setdefault(product_id, {})
    tags = product.setdefault("tags", [])
    #logs
    if "organic" not in tags:
        tags.append("organic")
        job.log.info(f"Organic tag added for {product_id}")
    else:
        job.log.info(f"{product_id} already tagged organic")

    return {
        "productId": product_id,
        "organicTagged": True,
        "tags": tags,
    }

async def check_for_orders_with_item(job: ConnectedJobContext) -> dict[str, object]:
    #read the process variables supplied
    variables = job.variables.to_dict()
    product_id = variables.get("productId")

    #reject the job if no product ID was supplied

    if not isinstance(product_id,str) or not product_id.strip():
        raise ValueError("productId must be a non empty string")

    #Somewhat inefficient search for the product id in the orders, this woudl realistically be quicker with a database.
    order_ids=[]

    for order in ORDERS.keys():
        if product_id in ORDERS[order].keys():
            order_ids.append(order)

    await asyncio.sleep(1)

    job.log.info(f"Found {len(order_ids)} orders containing product ({product_id})")

    return {
        "productId": product_id,
        "orderIds": order_ids
    }

async def update_order_information(job:ConnectedJobContext) -> dict[str, object]:
    #read the process variables supplied
    variables = job.variables.to_dict()
    product_id = variables.get("productId")
    order_id = variables.get("orderId")

    #reject the job if no product ID or order ID was supplied
    if not isinstance(product_id, str) or not isinstance(order_id, str) or not product_id.strip() or not order_id.strip():
        raise ValueError("productId and orderId must be non empty strings")

    order = ORDERS[order_id]
    quantity = ORDERS[order_id].pop(product_id)

    await asyncio.sleep(1)

    job.log.info(f"Order ({order_id}) updated, product {product_id} removed")

    return {
        "productId": product_id,
        "orderId": order_id,
        "orderStatus": "Updated",
        "productQuantity": quantity,
    }

#---------------PAYMENT----------------------------------------------
#---------------MESSAGING TASKS--------------------------------------
async def send_refund_confirmation(job: ConnectedJobContext) ->dict[str, object]:
    v=job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="refundConfirmation",
            correlation_key=v["orderId"],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "transactionId": v["transactionId"],
                    "transactionTime": v["transactionTime"],
                    "transactionQuantity": v["transactionQuantity"],
                    "transactionRecipient": v["transactionRecipient"],
                    "transactionStatus": v["transactionStatus"],

                }
            )
        )
    )
    job.log.info(f"[PAYMENT] sent refund confirmation for orderId ({v['orderId']}), with transaction time {v['transactionTime']}")
#---------------SERVICE TASKS----------------------------------------
async def simulate_payment(job: ConnectedJobContext) -> dict[str, object]:
    #read the process variables supplied
    variables = job.variables.to_dict()
    quantity_pence = variables.get("refundAmount")
    sender = "BRISTOL FARM MARKETPLACE"
    client = variables.get("recipient")
    print(quantity_pence)

    if isinstance(quantity_pence, bool) or not isinstance(quantity_pence, (int)) or quantity_pence<=0:
        raise ValueError("quantity must be a float")

    quantity_pounds = quantity_pence/100

    transaction_id = max(TRANSACTIONS, default=0)+1

    transaction_time = datetime.now().strftime("%d%m%Y %H:%M")

    TRANSACTIONS[transaction_id] = {"sender": sender, "client":client, "quantity": quantity_pence, "datetime": transaction_time}

    await asyncio.sleep(1)

    job.log.info(f"Processed payment of £{quantity_pounds} to {client} at {transaction_time}")

    return{
        "transactionId": transaction_id,
        "transactionTime": transaction_time,
        "transactionQuantity": quantity_pence,
        "transactionRecipient": client,
        "transactionStatus": "Completed",
    }
#--------------CUSTOMER-------------------------------------------------
async def send_customer_decision(job:ConnectedJobContext) -> dict[str, object]:
    v=job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="customerDecision",
            correlation_key=v["orderId"],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict(
                {
                    "orderId": v["orderId"],
                    "keepItem": v["keepItem"]

                }
            )
        )
    )
    return{
        "orderId": v["orderId"],
        "keepItem": v["keepItem"],
    }

#------------Organic Certifier----------------------------
#-------------MESSAGING TASKS------------------------------
async def send_verification_status(job: ConnectedJobContext) -> dict[str, object]:
    v = job.variables.to_dict()
    await job.client.publish_message(
        data=MessagePublicationRequest(
            name="receiveVerificationStatus",
            correlation_key=v["productId"],
            time_to_live=30_000,
            variables=MessagePublicationRequestVariables.from_dict({
                "productId": v['productId'],
                "certificateExpiryDate": v["certificateExpiryDate"],
                "certificationProof": v["certificationProof"],
                "certificationStatus": v["certificationStatus"]
            })
        )
    )
    return{
        "productId": v['productId'],
        "certificateExpiryDate": v["certificateExpiryDate"],
        "certificationProof": v["certificationProof"],
        "certificationStatus": v["certificationStatus"]
    }

#--------------REGISTER WORKERS-----------------------------------------
def register_workers(client: CamundaAsyncClient) -> None:
    #--------------------PRODUCER---------------------------------
    #--------------------SEND/RECEIVE TASKS-----------------------
    client.create_job_worker(
        config=WorkerConfig(
            job_type="producer-send-deletion",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="producer-send-deletion"
        ),
        callback=send_delete_product,
        execution_strategy="async"

    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="producer-send-request-products",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="producer-send-request-products",
        ),
        callback=send_request_products,
        execution_strategy="async"

    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="producer-send-update",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="producer-send-update",
        ),
        callback=send_update_inventory_request,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type ="producer-send-add",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="producer-send-add"
        ),
        callback=send_add_inventory_request,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type = "producer-send-organic-certification",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="producer-send-organic-certification"
        ),
        callback=send_organic_certification_proof,
        execution_strategy="async"
    )
    #--------------------MARKETPLACE-------------------------------
    #--------------------SEND/RECEIVE TASKS------------------------
    client.create_job_worker(
        config = WorkerConfig(
            job_type="marketplace-send-deletion-status",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-deletion-status"
        ),
        callback=send_product_deleted,
        execution_strategy="async"

    )
    
    client.create_job_worker(
        config = WorkerConfig(
            job_type="marketplace-send-add-status",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-add-status"
        ),
        callback=send_product_added,
        execution_strategy="async"

    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-send-update-status",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-update-status"
        ),
        callback=send_product_updated,
        execution_strategy="async"
    )


    client.create_job_worker(
        config=WorkerConfig(
            job_type="send-request-refund-processing",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-request-refund-processing"
        ),
        callback=send_request_refund_to_customer,
        execution_strategy="async"

    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-send-customer-refund-notification",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-customer-refund-notification"
        ),
        callback=send_customer_refund_notification,
        execution_strategy="async"

    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-send-producer-products",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-producer-products",
        ),
        callback=send_marketplace_producer_products,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-request-organic-proof",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-request-organic-proof"
        ),
        callback=send_request_organic_proof,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-send-item-processing",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-item-processing"
        ),
        callback=send_processing_confirmation,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-request-organic-certification",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-request-organic-proof"
        ),
        callback=send_request_organic_verification,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-send-verification-results",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-verification-results"
        ),
        callback=send_verification_results,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-send-order-update",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-send-order-update"
        ),
        callback=send_order_update_information,
        execution_strategy="async"
    )
    client.create_job_worker(
        config=WorkerConfig(
            job_type="marketplace-request-organic-verification",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-request-organic-verification"
        ),
        callback=send_request_organic_verification,
        execution_strategy="async"
    )
    #--------------------SERVICE TASKS-----------------------------
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="publish-listing",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-publish-listing",
        ),
        # Run this callback each time the worker receives a publish job.
        callback=publish_listing,
        execution_strategy="async",
    ),
    
    client.create_job_worker(
        config=WorkerConfig(
            # Match the Type field on the Coffee Shop message throw event.
            job_type="delete-listing",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-delete-listing",
        ),
        callback=delete_listing,
        execution_strategy="async",
    ),

    client.create_job_worker(
        config=WorkerConfig(
            job_type="archive-listing",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-archive-listing",
        ),
        callback=archive_listing,
        execution_strategy="async",
    ),  
    
    client.create_job_worker(
        config=WorkerConfig(
            # Match the Type field on the Coffee Shop message throw event.
            job_type="g3-validate-product",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-validate-product",
        ),
        callback=validate_product,
        execution_strategy="async",
    ),

    client.create_job_worker(
        config=WorkerConfig(
            job_type="add-organic-tag",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-add-organic-tag",
        ),
        callback=add_organic_tag,
        execution_strategy="async",
    ),

    client.create_job_worker(
        config=WorkerConfig(
            job_type="calculate-refund-quantity",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-calculate-refund-quantity",
        ),
        callback=calculate_refund_quantity,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            job_type="check-for-orders-with-item",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-check-for-orders-with-item",
        ),
        callback=check_for_orders_with_item,
        execution_strategy="async",
    ),
    client.create_job_worker(
        config=WorkerConfig(
            job_type="update-order-information",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-update-order-information",
        ),
        callback=update_order_information,
        execution_strategy="async",
    ),
    #----------PAYMENT PROVIDER----------------------
    #----------MESSAGING TASKS-----------------------
    client.create_job_worker(
        config=WorkerConfig(
            job_type="payment-send-refund-confirmation",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="payment-send-refund-confirmation"
        ),
        callback=send_refund_confirmation,
        execution_strategy="async"
    )
    #----------SERVICE TASKS------------------------
    client.create_job_worker(
        config=WorkerConfig(
            job_type="simulate-payment",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="payment-simulate-payment"
        ),
        callback=simulate_payment,
        execution_strategy="async",
    ),
    #----------CUSTOMER-----------------------------
    #----------MESSAGING TASKS----------------------
    client.create_job_worker(
        config=WorkerConfig(
            job_type="customer-send-decision",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="customer-send-decision"
        ),
        callback=send_customer_decision,
        execution_strategy='async'
    )
    #----------ORGANIC CERTIFIER--------------------
    client.create_job_worker(
        config=WorkerConfig(
            job_type="certifier-send-verification-status",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="certifier-send-verification-status"
        ),
        callback=send_verification_status,
        execution_strategy="async"
    )


# async def process_payment(job: ConnectedJobContext) -> dict[str, object]:
#     # Read the process variables supplied to this job.
#     variables = job.variables.to_dict()
#     quantity = variables.get("quantity", 1)

#     # Accept whole-number quantities from 1 to 10, including values like 2.0.
#     # Reject booleans explicitly because Python treats bool as a subtype of int.
#     if (
#         isinstance(quantity, bool)
#         or not isinstance(quantity, (int, float))
#         or not 1 <= quantity <= 10
#         or quantity != int(quantity)
#     ):
#         raise ValueError("quantity must be an integer from 1 to 10")

#     # Read the number of previous declines, defaulting to zero for a new order.
#     attempts = int(variables.get("paymentAttempts", 0))
#     method = variables.get("paymentType")

#     # Cash is approved automatically in this simulation.
#     # Card payment is approved when the form supplies cardResult = "approved".
#     approved = method == "cash" or (
#         method == "card" and variables.get("cardResult") == "approved"
#     )

#     if not approved:
#         attempts += 1

#         # On the third decline, throw the error caught by the BPMN boundary event.
#         if attempts >= 3:
#             raise JobError(
#                 error_code="PAYMENT-001",
#                 message="Three simulated payment declines",
#             )

#     # Generate the order number on the first completed attempt and reuse it
#     # on subsequent attempts. The message workers will use it for correlation.
#     order = variables.get("orderNumber") or f"ORD-{uuid.uuid4().hex[:8].upper()}"

#     # Simulate a short payment delay without blocking the other workers.
#     await asyncio.sleep(1)

#     status = "SUCCESS" if approved else "FAILED"
#     job.log.info(f"Payment {status} for {order}")

#     # Return the variables that the BPMN process needs after payment.
#     # Each cup costs £2 in this simulation.
#     return {
#         "orderNumber": order,
#         "totalAmount": int(quantity) * 2.0,
#         "paymentType": method,
#         "paymentAttempts": attempts,
#         "paymentStatus": status,
#         "paymentMessage": "Simulated payment " + status.lower(),
#     }

# async def send_delay_notice(job: ConnectedJobContext) -> dict[str, object]:
#     order_number = job.variables.to_dict().get("orderNumber")

#     # The Cash path can reach this worker without an order number.
#     if not isinstance(order_number, str) or not order_number.strip():
#         order_number = f"ORD-{uuid.uuid4().hex[:8].upper()}"

#     # Publish the order number as both the correlation key and a message variable.
#     await job.client.publish_message(
#         data=MessagePublicationRequest(
#             name="delay_notification",
#             correlation_key=order_number,
#             message_id=f"delay_notification:{order_number}",
#             time_to_live=60_000,
#             variables=MessagePublicationRequestVariables.from_dict(
#                 {"orderNumber": order_number}
#             ),
#         )
#     )

# async def generate_order_number(job: ConnectedJobContext) -> dict[str, object]:
# # Generate an order number such as ORD-A12B34CD.
#     return {"orderNumber": f"ORD-{uuid.uuid4().hex[:8].upper()}"}

# # Save the same order number in the sending Coffee Shop process.
#     return {
#     "orderNumber": order_number,
#     "delayNoticeSent": True,
#     }

# async def send_request_for_refund(
#     job: ConnectedJobContext,
# ) -> dict[str, object]:
#     # Get the order number from the Customer process.
#     order_number = job.variables.to_dict()["orderNumber"]

#     # Publish the refund request for this order.
#     await job.client.publish_message(
#         data=MessagePublicationRequest(
#             name="request_refund_message",
#             correlation_key=order_number,  # Match the waiting Coffee Shop instance.
#             message_id=f"request_refund:{order_number}",
#             time_to_live=60_000,
#             variables=MessagePublicationRequestVariables.from_dict(
#                 {"orderNumber": order_number}  # Also send it in the message payload.
#             ),
#         )
#     )

#     # Set this variable in the sending Customer process.
#     return {"refundRequestSent": True}
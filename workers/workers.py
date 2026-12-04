import asyncio
import uuid
from datetime import date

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
PRODUCTS = {"001": {"name":"flour", "description":"Bristol's award winning plain flour!", "price": 200, "quantity": 10, "availabilityStart":"01/12/2026", "availabilityEnd": "01/01/2027", "status": "LIVE"}}


async def publish_listing(job: ConnectedJobContext) -> dict[str, object]:
    # Read the process variables supplied to this job.
    variables = job.variables.to_dict()
    product_id = variables.get("productId")
    product_name = variables.get("productName")

    # Reject the job if no product ID was supplied.
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")

    # Mark the product as live on the marketplace.
    PRODUCTS[product_id] = {"name": product_name, "status": "LIVE"}
    
    # Short delay to simulate the time taken to publish a listing without blocking other workers.
    await asyncio.sleep(1)
    
    job.log.info(f"Listing LIVE for {product_id}")    
    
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
    # Field keys from the "Add item information" form (add-item-information-0h8qfup).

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
    removed_quantity = variables.get("removedQuantity", 0)

    # Reject the job if no product ID or order ID was supplied.
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")
    if not isinstance(order_id, str) or not order_id.strip():
        raise ValueError("orderId must be a non-empty string")

    # Look up the product price in pence (e.g. 200 = £2.00).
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
    }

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

async def add_organic_tag(job: ConnectedJobContext) -> dict[str, object]:
    # read the process variables
    variables = job.variables.to_dict()
    product_id = variables.get("productId")
    #validate the input
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValueError("productId must be a non-empty string")
    if variables.get("Organic") is not True:
        raise ValueError("AddOrganicTag reached but Organic is not true")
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

def register_workers(client: CamundaAsyncClient) -> None:
    client.create_job_worker(
        config=WorkerConfig(
            # Match the job type configured on the BPMN service task.
            job_type="PublishListing",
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
            job_type="DeleteListing",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-delete-listing",
        ),
        callback=delete_listing,
        execution_strategy="async",
    ),
    
    client.create_job_worker(
        config=WorkerConfig(
            # Match the Type field on the Coffee Shop message throw event.
            job_type="ValidateProduct",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-validate-product",
        ),
        callback=validate_product,
        execution_strategy="async",
    ),

    client.create_job_worker(
        config=WorkerConfig(
            job_type="AddOrganicTag",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-add-organic-tag",
        ),
        callback=add_organic_tag,
        execution_strategy="async",
    ),

    client.create_job_worker(
        config=WorkerConfig(
            job_type="CalculateRefundQuantity",
            job_timeout_milliseconds=30_000,
            max_concurrent_jobs=5,
            worker_name="marketplace-calculate-refund-quantity",
        ),
        callback=calculate_refund_quantity,
        execution_strategy="async",
    ),
 
    # client.create_job_worker(
    #     config=WorkerConfig(
    #         # Match the job type on the Customer message throw event.
    #         job_type="send_request_for_refund",
    #         job_timeout_milliseconds=30_000,
    #         max_concurrent_jobs=5,
    #         worker_name="coffee-request-refund-notification",
    #     ),
    #     callback=send_request_for_refund,
    #     execution_strategy="async",
    # ),
    # client.create_job_worker(
    #     config=WorkerConfig(
    #         job_type="generate-order",
    #         job_timeout_milliseconds=30_000,
    #         max_concurrent_jobs=5,
    #         worker_name="coffee-generate-order",
    #     ),
    #     callback=generate_order_number,
    #     execution_strategy="async",
    # )
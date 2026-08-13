import base64, json, os, boto3

sns = boto3.client("sns")
TOPIC_ARN = os.environ["TOPIC_ARN"]

# Simple interpretable fraud-scoring model (rule-weighted logistic-style score).
# In project #3 this gets replaced by a real SageMaker-trained model endpoint.
def score(txn):
    s = 0.0
    if txn["amount"] > 5000: s += 0.45
    elif txn["amount"] > 2000: s += 0.25
    if txn["country"] != txn["home_country"]: s += 0.30
    if txn["hour"] < 6: s += 0.15
    if txn["merchant_category"] in ("crypto", "gambling", "wire_transfer"): s += 0.25
    return min(s, 1.0)

def lambda_handler(event, context):
    flagged = 0
    for record in event["Records"]:
        txn = json.loads(base64.b64decode(record["kinesis"]["data"]))
        risk = score(txn)
        status = "FRAUD_SUSPECTED" if risk >= 0.6 else "OK"
        print(json.dumps({"txn_id": txn["txn_id"], "risk": round(risk, 2), "status": status}))

        if status == "FRAUD_SUSPECTED":
            flagged += 1
            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject=f"FRAUD ALERT - txn {txn['txn_id']} (risk {risk:.2f})",
                Message=json.dumps(txn, indent=2),
            )
    return {"processed": len(event["Records"]), "flagged": flagged}

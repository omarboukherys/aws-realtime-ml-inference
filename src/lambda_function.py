import base64, json, os, boto3

sns = boto3.client("sns")
smrt = boto3.client("sagemaker-runtime")
TOPIC_ARN = os.environ["TOPIC_ARN"]
ENDPOINT = os.environ.get("ENDPOINT_NAME", "fraud-endpoint")

RISKY = ("crypto", "gambling", "wire_transfer")

def score(txn):
    """Call the SageMaker XGBoost endpoint (trained via the MLOps pipeline repo)."""
    features = "{},{},{},{},{}".format(
        txn["amount"],
        1 if txn["country"] != txn["home_country"] else 0,
        txn["hour"],
        1 if txn["merchant_category"] in RISKY else 0,
        txn.get("txn_last_24h", 3),
    )
    resp = smrt.invoke_endpoint(EndpointName=ENDPOINT, ContentType="text/csv", Body=features)
    return float(resp["Body"].read().decode())

def lambda_handler(event, context):
    flagged = 0
    for record in event["Records"]:
        txn = json.loads(base64.b64decode(record["kinesis"]["data"]))
        risk = score(txn)
        status = "FRAUD_SUSPECTED" if risk >= 0.5 else "OK"
        print(json.dumps({"txn_id": txn["txn_id"], "risk": round(risk, 4), "status": status}))
        if status == "FRAUD_SUSPECTED":
            flagged += 1
            sns.publish(
                TopicArn=TOPIC_ARN,
                Subject=f"FRAUD ALERT - txn {txn['txn_id']} (risk {risk:.2f})",
                Message=json.dumps(txn, indent=2),
            )
    return {"processed": len(event["Records"]), "flagged": flagged}

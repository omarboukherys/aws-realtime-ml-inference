import boto3, json, random, sys, time, uuid

kinesis = boto3.client("kinesis", region_name="us-east-1")
STREAM = "transactions"

COUNTRIES = ["MA", "FR", "US", "AE", "NG"]
CATEGORIES = ["grocery", "electronics", "restaurant", "travel", "crypto", "gambling", "wire_transfer"]

def make_txn(force_fraud=False):
    home = "MA"
    if force_fraud:
        return {
            "txn_id": str(uuid.uuid4())[:8],
            "amount": round(random.uniform(5500, 15000), 2),
            "country": random.choice(["NG", "AE", "US"]),
            "home_country": home,
            "hour": random.randint(1, 5),
            "merchant_category": random.choice(["crypto", "wire_transfer"]),
        }
    return {
        "txn_id": str(uuid.uuid4())[:8],
        "amount": round(random.uniform(10, 1500), 2),
        "country": home if random.random() < 0.9 else "FR",
        "home_country": home,
        "hour": random.randint(8, 22),
        "merchant_category": random.choice(CATEGORIES[:4]),
    }

def run(n=20, fraud_every=7):
    for i in range(n):
        txn = make_txn(force_fraud=(i % fraud_every == fraud_every - 1))
        kinesis.put_record(StreamName=STREAM, Data=json.dumps(txn), PartitionKey=txn["txn_id"])
        print(f"sent {txn['txn_id']} amount={txn['amount']} {txn['merchant_category']} {txn['country']}")
        time.sleep(0.5)

if __name__ == "__main__":
    run(int(sys.argv[1]) if len(sys.argv) > 1 else 20)

# Real-Time Serverless ML Inference on AWS

Event-driven fraud detection pipeline: streaming transactions scored in near real time, with instant email alerting on suspicious activity. Fully serverless — zero idle cost.

## Architecture

```
Producer (transactions) ──> Amazon Kinesis (stream)
                                  │  event source mapping (batch 10)
                                  ▼
                            AWS Lambda (fraud scoring, ~1.5 ms/record)
                                  │  risk ≥ 0.6
                                  ▼
                            Amazon SNS ──> email alert (FRAUD ALERT + full payload)
```

## How it works

- **Ingestion:** `src/producer.py` simulates card transactions (amount, country, hour, merchant category) and pushes them to a Kinesis stream; ~1 in 7 is a crafted fraud pattern (large overseas wire/crypto at night).
- **Scoring:** a Lambda, triggered by Kinesis event source mapping, decodes each record and computes an interpretable risk score (rule-weighted features). Observed latency: **~1.5 ms per record** after cold start.
- **Alerting:** any transaction with risk ≥ 0.6 is published to an SNS topic → immediate email with the full transaction payload.
- **Observability:** every scored transaction is logged as structured JSON to CloudWatch (`{"txn_id", "risk", "status"}`).

## Run it

```bash
pip install -r requirements.txt
aws kinesis create-stream --stream-name transactions --shard-count 1
aws sns create-topic --name fraud-alerts        # + subscribe your email
# deploy src/lambda_function.py with a role allowing Kinesis read + SNS publish
# add the event source mapping (see commands in repo history)

python src/producer.py 30    # sends 30 txns, ~4 frauds -> 4 email alerts
aws logs tail /aws/lambda/fraud-scorer --since 5m
```

## Design decisions & cost

| Choice                       | Alternative             | Why                                                                        |
| ---------------------------- | ----------------------- | -------------------------------------------------------------------------- |
| Kinesis provisioned, 1 shard | On-demand mode          | predictable $0.015/h for a demo workload                                   |
| Rule-based scorer in Lambda  | SageMaker endpoint      | zero idle cost; endpoint swap is the roadmap (see companion MLOps project) |
| SNS email                    | SQS/EventBridge targets | human-visible alerting for the demo; targets are interchangeable           |

Total cost of building + demo runs: **< $1**. Deleting the stream stops all spend.

## Roadmap

- [ ] Swap rule-based scorer for a SageMaker endpoint trained via the companion [MLOps pipeline project](https://github.com/omarboukherys)
- [ ] Automated retraining loop: Step Functions + EventBridge schedule
- [ ] Dead-letter queue + bisect-on-error for poison records

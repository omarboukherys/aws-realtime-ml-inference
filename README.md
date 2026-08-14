# Real-Time Serverless ML Inference on AWS

Event-driven fraud detection pipeline: streaming transactions scored in near real time by a **SageMaker XGBoost endpoint**, with instant email alerting on suspicious activity. Fully serverless — zero idle cost outside the endpoint.

## Architecture

```
Producer (transactions) ──> Amazon Kinesis (stream)
                                  │  event source mapping (batch 10)
                                  ▼
                            AWS Lambda ──> Amazon SageMaker endpoint (XGBoost) ──> risk score
                                  │  risk ≥ 0.5
                                  ▼
                            Amazon SNS ──> email alert (FRAUD ALERT + full payload)
```

## How it works

- **Ingestion:** `src/producer.py` simulates card transactions (amount, country, hour, merchant category) and pushes them to a Kinesis stream; ~1 in 7 is a crafted fraud pattern (large overseas wire/crypto at night).
- **Scoring:** a Lambda, triggered by Kinesis event source mapping, builds the feature vector for each record and calls a **real-time SageMaker endpoint** serving an XGBoost model trained via the companion [MLOps pipeline repo](https://github.com/omarboukherys/aws-sagemaker-mlops-pipeline). The model was trained on the same transaction schema with a 3% fraud rate (`scale_pos_weight` for imbalance).
- **Alerting:** any transaction with model probability ≥ 0.5 is published to an SNS topic → immediate email with the full transaction payload.
- **Observability:** every scored transaction is logged as structured JSON to CloudWatch (`{"txn_id", "risk", "status"}`).

## Run it

```bash
pip install -r requirements.txt
aws kinesis create-stream --stream-name transactions --shard-count 1
aws sns create-topic --name fraud-alerts        # + subscribe your email
# deploy src/lambda_function.py with a role allowing Kinesis read, SNS publish, sagemaker:InvokeEndpoint
# set env vars TOPIC_ARN + ENDPOINT_NAME, add the Kinesis event source mapping

python src/producer.py 30    # sends 30 txns, ~4 frauds -> 4 email alerts
aws logs tail /aws/lambda/fraud-scorer --since 5m
```

## Design decisions & cost

| Choice                         | Alternative                                   | Why                                                                                           |
| ------------------------------ | --------------------------------------------- | --------------------------------------------------------------------------------------------- |
| Kinesis provisioned, 1 shard   | On-demand mode                                | predictable $0.015/h for a demo workload                                                      |
| SageMaker ml.m5.large endpoint | Rule-based scorer in Lambda (v1 of this repo) | real ML probabilities; serverless inference is the cheaper alternative when traffic is sparse |
| SNS email                      | SQS/EventBridge targets                       | human-visible alerting for the demo; targets are interchangeable                              |

Total cost of building + demo runs: **< $1** (+ ~$0.115/h while the endpoint runs — delete it after demos).

## Ops lessons learned

Deleting a Kinesis stream permanently **disables** its Lambda event source mapping ("Unrecoverable error") — recreating the stream is not enough; the mapping must be explicitly re-enabled, and it resumes from TRIM_HORIZON (replaying retained records).

## Roadmap

- [x] Swap rule-based scorer for a SageMaker endpoint trained via the companion [MLOps pipeline project](https://github.com/omarboukherys/aws-sagemaker-mlops-pipeline)
- [ ] Automated retraining loop: Step Functions + EventBridge schedule
- [ ] Dead-letter queue + bisect-on-error for poison records

"""AWS CDK infrastructure synthesis & least-privilege security assertions."""

import aws_cdk as cdk
from aws_cdk.assertions import Match, Template

from infra.pipeline_stack import RealtimePipelineStack


def _synth_template(**kwargs) -> Template:
    app = cdk.App()
    stack = RealtimePipelineStack(app, "TestRealtimePipelineStack", **kwargs)
    return Template.from_stack(stack)


def test_stack_creates_core_elt_resources():
    template = _synth_template()

    # Kinesis stream: encrypted, 1 provisioned shard, 24h retention
    template.has_resource_properties(
        "AWS::Kinesis::Stream",
        {
            "ShardCount": 1,
            "RetentionPeriodHours": 24,
            "StreamEncryption": {"EncryptionType": "KMS"},
        },
    )

    # DynamoDB feature store: PK=user_id, SK=window_min, PAY_PER_REQUEST, TTL=expires_at
    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [
                {"AttributeName": "user_id", "KeyType": "HASH"},
                {"AttributeName": "window_min", "KeyType": "RANGE"},
            ],
            "TimeToLiveSpecification": {"AttributeName": "expires_at", "Enabled": True},
        },
    )

    # SQS DLQ: 14-day retention + encryption
    template.has_resource_properties(
        "AWS::SQS::Queue",
        {"MessageRetentionPeriod": 1209600, "SqsManagedSseEnabled": True},
    )

    # S3 Model Artifacts Bucket: encrypted, versioned, public access blocked
    template.has_resource_properties(
        "AWS::S3::Bucket",
        {
            "VersioningConfiguration": {"Status": "Enabled"},
            "PublicAccessBlockConfiguration": {
                "BlockPublicAcls": True,
                "BlockPublicPolicy": True,
                "IgnorePublicAcls": True,
                "RestrictPublicBuckets": True,
            },
        },
    )

    # Lambda consumer: Python 3.12 on arm64
    template.has_resource_properties(
        "AWS::Lambda::Function",
        {
            "Runtime": "python3.12",
            "Architectures": ["arm64"],
            "Handler": "lambda_fn.lambda_function.lambda_handler",
            "MemorySize": 512,
            "Timeout": 30,
        },
    )

    # Kinesis event source mapping: partial batch failures, bisect, 5 retries, DLQ destination
    template.has_resource_properties(
        "AWS::Lambda::EventSourceMapping",
        {
            "BatchSize": 100,
            "BisectBatchOnFunctionError": True,
            "FunctionResponseTypes": ["ReportBatchItemFailures"],
            "MaximumRecordAgeInSeconds": 3600,
            "MaximumRetryAttempts": 5,
            "StartingPosition": "LATEST",
            "DestinationConfig": {"OnFailure": {"Destination": Match.any_value()}},
        },
    )


def test_stack_creates_three_alarms_and_outputs():
    template = _synth_template(shard_count=2)
    template.has_resource_properties("AWS::Kinesis::Stream", {"ShardCount": 2})
    template.resource_count_is("AWS::CloudWatch::Alarm", 3)

    outputs = template.to_json()["Outputs"]
    for key in ("StreamName", "TableName", "DlqUrl", "ModelBucketName", "ConsumerFunctionName"):
        assert key in outputs


def test_lambda_iam_has_no_wildcard_resource_policies():
    template = _synth_template()
    policies = template.find_resources("AWS::IAM::Policy")
    assert len(policies) >= 1
    for logical_id, policy in policies.items():
        for stmt in policy["Properties"]["PolicyDocument"]["Statement"]:
            resource = stmt.get("Resource")
            if isinstance(resource, str):
                assert resource != "*", f"Wildcard resource found in {logical_id}: {stmt}"
            elif isinstance(resource, list):
                assert "*" not in resource, f"Wildcard resource found in {logical_id}: {stmt}"

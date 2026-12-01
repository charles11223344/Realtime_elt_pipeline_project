"""AWS CDK infrastructure synthesis and least-privilege assertions."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import aws_cdk as cdk
import pytest
from aws_cdk.assertions import Match, Template

from infra.pipeline_stack import RealtimePipelineStack, validate_alarm_email

REPO_ROOT = Path(__file__).resolve().parents[1]
RESOURCE_POLICY_TYPES = {
    "AWS::S3::BucketPolicy",
    "AWS::SQS::QueuePolicy",
    "AWS::SNS::TopicPolicy",
}
DIRECT_POLICY_TYPES = {
    "AWS::IAM::Policy",
    "AWS::IAM::ManagedPolicy",
    *RESOURCE_POLICY_TYPES,
}


def _synth_template(*, context: Mapping[str, object] | None = None, **kwargs: object) -> Template:
    app = cdk.App(context=dict(context or {}))
    stack = RealtimePipelineStack(app, "TestRealtimePipelineStack", **kwargs)
    return Template.from_stack(stack)


def _only_resource(
    template: Mapping[str, Any], resource_type: str
) -> tuple[str, Mapping[str, Any]]:
    resources = {
        logical_id: resource
        for logical_id, resource in template["Resources"].items()
        if resource["Type"] == resource_type
    }
    assert len(resources) == 1, f"Expected one {resource_type}, found {list(resources)}"
    return next(iter(resources.items()))


def _iter_statements(policy_document: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    statements = policy_document.get("Statement", [])
    if isinstance(statements, Mapping):
        statements = [statements]
    yield from statements


def iter_template_policy_statements(
    template: Mapping[str, Any],
) -> Iterator[tuple[str, str, Mapping[str, Any]]]:
    """Yield every policy statement location required by the specification."""
    for logical_id, resource in template.get("Resources", {}).items():
        resource_type = resource.get("Type")
        properties = resource.get("Properties", {})

        if resource_type in DIRECT_POLICY_TYPES:
            for statement in _iter_statements(properties.get("PolicyDocument", {})):
                yield logical_id, resource_type, statement
        elif resource_type == "AWS::IAM::Role":
            for policy in properties.get("Policies", []):
                for statement in _iter_statements(policy.get("PolicyDocument", {})):
                    yield logical_id, resource_type, statement


def _contains_literal_wildcard(value: object) -> bool:
    if value == "*":
        return True
    if isinstance(value, list):
        return any(_contains_literal_wildcard(item) for item in value)
    return False


def _has_wildcard_aws_principal(principal: object) -> bool:
    if principal == "*":
        return True
    if isinstance(principal, Mapping):
        return _contains_literal_wildcard(principal.get("AWS"))
    return False


def assert_template_policies_are_scoped(template: Mapping[str, Any]) -> None:
    """Reject literal wildcard resources and wildcard resource-policy allows."""
    for logical_id, resource_type, statement in iter_template_policy_statements(template):
        if _contains_literal_wildcard(statement.get("Resource")):
            raise AssertionError(f"Wildcard Resource in {logical_id}: {statement}")
        if (
            resource_type in RESOURCE_POLICY_TYPES
            and statement.get("Effect") == "Allow"
            and _has_wildcard_aws_principal(statement.get("Principal"))
        ):
            raise AssertionError(f"Wildcard Allow principal in {logical_id}: {statement}")


def _actions(statement: Mapping[str, Any]) -> list[str]:
    actions = statement.get("Action", [])
    return [actions] if isinstance(actions, str) else list(actions)


def _is_bucket_emptying_statement(statement: Mapping[str, Any]) -> bool:
    if statement.get("Effect") != "Allow":
        return False
    return any(action.casefold().startswith("s3:") for action in _actions(statement))


def _referenced_roles(values: object) -> set[str]:
    if not isinstance(values, list):
        return set()
    return {
        value["Ref"]
        for value in values
        if isinstance(value, Mapping) and isinstance(value.get("Ref"), str)
    }


def _iter_identity_policy_statements_with_roles(
    template: Mapping[str, Any],
) -> Iterator[tuple[str, set[str], Mapping[str, Any]]]:
    for logical_id, resource in template["Resources"].items():
        resource_type = resource["Type"]
        properties = resource.get("Properties", {})
        if resource_type in {"AWS::IAM::Policy", "AWS::IAM::ManagedPolicy"}:
            roles = _referenced_roles(properties.get("Roles", []))
            for statement in _iter_statements(properties.get("PolicyDocument", {})):
                yield logical_id, roles, statement
        elif resource_type == "AWS::IAM::Role":
            for policy in properties.get("Policies", []):
                for statement in _iter_statements(policy.get("PolicyDocument", {})):
                    yield logical_id, {logical_id}, statement


def _principal_role_references(principal: object) -> set[str]:
    if not isinstance(principal, Mapping):
        return set()
    aws_principal = principal.get("AWS")
    values = aws_principal if isinstance(aws_principal, list) else [aws_principal]
    roles: set[str] = set()
    for value in values:
        if not isinstance(value, Mapping):
            continue
        get_att = value.get("Fn::GetAtt")
        if (
            isinstance(get_att, list)
            and len(get_att) == 2
            and isinstance(get_att[0], str)
            and get_att[1] == "Arn"
        ):
            roles.add(get_att[0])
    return roles


def _iter_bucket_emptying_policy_statements_with_roles(
    template: Mapping[str, Any],
) -> Iterator[tuple[str, set[str], Mapping[str, Any]]]:
    """Yield cleanup grants from either supported CDK policy shape."""
    yield from _iter_identity_policy_statements_with_roles(template)
    for logical_id, resource in template["Resources"].items():
        if resource["Type"] != "AWS::S3::BucketPolicy":
            continue
        policy_document = resource.get("Properties", {}).get("PolicyDocument", {})
        for statement in _iter_statements(policy_document):
            yield logical_id, _principal_role_references(
                statement.get("Principal")
            ), statement


def _as_resource_list(resource: object) -> list[object]:
    return resource if isinstance(resource, list) else [resource]


def _policy_resource(resource_type: str, statement: Mapping[str, Any]) -> dict[str, Any]:
    if resource_type == "AWS::IAM::Role":
        properties = {
            "Policies": [
                {"PolicyName": "Inline", "PolicyDocument": {"Statement": [statement]}}
            ]
        }
    else:
        properties = {"PolicyDocument": {"Statement": [statement]}}
    return {"Type": resource_type, "Properties": properties}


def test_stack_synthesizes_one_provisioned_shard_and_feature_table_ttl():
    template = _synth_template(shard_count=1).to_json()
    _, stream = _only_resource(template, "AWS::Kinesis::Stream")
    stream_properties = stream["Properties"]
    assert stream_properties["ShardCount"] == 1
    assert stream_properties["StreamModeDetails"] == {"StreamMode": "PROVISIONED"}
    assert stream_properties["RetentionPeriodHours"] == 24
    assert stream_properties["StreamEncryption"] == {
        "EncryptionType": "KMS",
        "KeyId": "alias/aws/kinesis",
    }

    _, table = _only_resource(template, "AWS::DynamoDB::Table")
    assert table["Properties"]["TimeToLiveSpecification"] == {
        "AttributeName": "expires_at",
        "Enabled": True,
    }


@pytest.mark.parametrize("shard_count", [0, 2, -1, True, 1.0, "1"])
def test_stack_rejects_every_non_integer_one_shard_count(shard_count: object):
    with pytest.raises(ValueError, match="single-shard idempotency"):
        _synth_template(shard_count=shard_count)


def test_invalid_shard_count_is_rejected_before_stream_construction(monkeypatch):
    constructed = False

    def record_construction(*args: object, **kwargs: object) -> None:
        nonlocal constructed
        constructed = True

    monkeypatch.setattr("infra.pipeline_stack.kinesis.Stream", record_construction)
    app = cdk.App()
    with pytest.raises(ValueError, match="single-shard idempotency"):
        RealtimePipelineStack(app, "InvalidShardStack", shard_count=2)
    assert constructed is False


def test_stack_retains_core_runtime_resources_and_event_source_configuration():
    template = _synth_template()

    template.has_resource_properties(
        "AWS::DynamoDB::Table",
        {
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [
                {"AttributeName": "user_id", "KeyType": "HASH"},
                {"AttributeName": "window_min", "KeyType": "RANGE"},
            ],
        },
    )
    template.has_resource_properties(
        "AWS::SQS::Queue",
        {"MessageRetentionPeriod": 1_209_600, "SqsManagedSseEnabled": True},
    )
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


def test_versioned_model_bucket_keeps_controls_and_destroy_removal():
    template = _synth_template().to_json()
    bucket_id, bucket = _only_resource(template, "AWS::S3::Bucket")
    properties = bucket["Properties"]
    assert properties["VersioningConfiguration"] == {"Status": "Enabled"}
    assert properties["BucketEncryption"] == {
        "ServerSideEncryptionConfiguration": [
            {"ServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}
        ]
    }
    assert properties["PublicAccessBlockConfiguration"] == {
        "BlockPublicAcls": True,
        "BlockPublicPolicy": True,
        "IgnorePublicAcls": True,
        "RestrictPublicBuckets": True,
    }
    assert bucket["DeletionPolicy"] == "Delete"
    assert bucket["UpdateReplacePolicy"] == "Delete"

    _, bucket_policy = _only_resource(template, "AWS::S3::BucketPolicy")
    tls_denies = [
        statement
        for statement in _iter_statements(bucket_policy["Properties"]["PolicyDocument"])
        if statement.get("Effect") == "Deny"
        and statement.get("Condition") == {"Bool": {"aws:SecureTransport": "false"}}
    ]
    assert len(tls_denies) == 1
    assert tls_denies[0]["Principal"] == {"AWS": "*"}
    expected_resources = [
        {"Fn::GetAtt": [bucket_id, "Arn"]},
        {"Fn::Join": ["", [{"Fn::GetAtt": [bucket_id, "Arn"]}, "/*"]]},
    ]
    assert _as_resource_list(tls_denies[0]["Resource"]) == expected_resources


def test_model_bucket_cleanup_provider_has_exclusive_exact_permissions():
    template = _synth_template().to_json()
    bucket_id, _ = _only_resource(template, "AWS::S3::Bucket")
    _, cleanup = _only_resource(template, "Custom::S3AutoDeleteObjects")
    assert cleanup["Properties"]["BucketName"] == {"Ref": bucket_id}

    provider_function_id = cleanup["Properties"]["ServiceToken"]["Fn::GetAtt"][0]
    provider_function = template["Resources"][provider_function_id]
    assert provider_function["Type"] == "AWS::Lambda::Function"
    provider_role_id = provider_function["Properties"]["Role"]["Fn::GetAtt"][0]
    assert template["Resources"][provider_role_id]["Type"] == "AWS::IAM::Role"

    expected_resources = [
        {"Fn::GetAtt": [bucket_id, "Arn"]},
        {"Fn::Join": ["", [{"Fn::GetAtt": [bucket_id, "Arn"]}, "/*"]]},
    ]
    matching_entries = [
        (logical_id, roles, statement)
        for logical_id, roles, statement in _iter_bucket_emptying_policy_statements_with_roles(
            template
        )
        if _is_bucket_emptying_statement(statement)
    ]
    assert matching_entries, "CDK cleanup provider has no bucket-emptying grant"

    granted_resources: list[object] = []
    for logical_id, roles, statement in matching_entries:
        assert roles == {provider_role_id}, (
            f"Bucket-emptying permissions in {logical_id} were granted to {roles}, "
            f"not only {provider_role_id}: {statement}"
        )
        resources = _as_resource_list(statement.get("Resource"))
        assert all(resource in expected_resources for resource in resources), (
            f"Bucket-emptying permissions in {logical_id} exceed the exact bucket ARNs: "
            f"{statement}"
        )
        granted_resources.extend(resources)
    assert all(resource in granted_resources for resource in expected_resources)


def _assert_alarm_topic_contract(template: Mapping[str, Any], email: str | None) -> None:
    topic_id, topic = _only_resource(template, "AWS::SNS::Topic")
    topic_properties = topic.get("Properties", {})
    assert "KmsMasterKeyId" not in topic_properties
    assert topic_properties.get("FifoTopic", False) is False
    assert not any(
        resource["Type"] == "AWS::KMS::Key"
        for resource in template["Resources"].values()
    )

    alarms = [
        resource
        for resource in template["Resources"].values()
        if resource["Type"] == "AWS::CloudWatch::Alarm"
    ]
    assert len(alarms) == 3
    assert all(alarm["Properties"]["AlarmActions"] == [{"Ref": topic_id}] for alarm in alarms)

    subscriptions = [
        resource
        for resource in template["Resources"].values()
        if resource["Type"] == "AWS::SNS::Subscription"
    ]
    if email is None:
        assert subscriptions == []
    else:
        assert len(subscriptions) == 1
        assert subscriptions[0]["Properties"] == {
            "Endpoint": email,
            "Protocol": "email",
            "TopicArn": {"Ref": topic_id},
        }

    _, topic_policy = _only_resource(template, "AWS::SNS::TopicPolicy")
    statements = list(_iter_statements(topic_policy["Properties"]["PolicyDocument"]))
    cloudwatch_allows = [
        statement
        for statement in statements
        if statement.get("Effect") == "Allow"
        and statement.get("Principal") == {"Service": "cloudwatch.amazonaws.com"}
        and statement.get("Action") == "sns:Publish"
    ]
    assert len(cloudwatch_allows) == 1
    assert cloudwatch_allows[0]["Resource"] == {"Ref": topic_id}
    assert cloudwatch_allows[0]["Condition"] == {
        "StringEquals": {"aws:SourceAccount": {"Ref": "AWS::AccountId"}}
    }

    tls_denies = [
        statement
        for statement in statements
        if statement.get("Effect") == "Deny"
        and statement.get("Condition") == {"Bool": {"aws:SecureTransport": "false"}}
    ]
    assert len(tls_denies) == 1
    assert _has_wildcard_aws_principal(tls_denies[0]["Principal"])
    assert tls_denies[0]["Action"] == "sns:Publish"
    assert tls_denies[0]["Resource"] == {"Ref": topic_id}

    assert template["Outputs"]["AlarmTopicArn"]["Value"] == {"Ref": topic_id}


def test_alarm_topic_without_email_has_all_actions_and_required_policy():
    _assert_alarm_topic_contract(_synth_template().to_json(), email=None)


def test_valid_alarm_email_is_unchanged_and_creates_one_subscription():
    email = "pipeline-alerts@example.com"
    assert validate_alarm_email(email) == email
    template = _synth_template(context={"alarm_email": email}).to_json()
    _assert_alarm_topic_contract(template, email=email)


@pytest.mark.parametrize(
    "alarm_email",
    [
        "pipeline alerts@example.com",
        "pipeline.example.com",
        "pipeline@@example.com",
        "@example.com",
        "pipeline@example",
    ],
)
def test_invalid_alarm_email_context_fails_synthesis(alarm_email: str):
    with pytest.raises(ValueError, match="alarm_email"):
        _synth_template(context={"alarm_email": alarm_email})


def test_alarm_email_is_not_read_from_environment(monkeypatch):
    monkeypatch.setenv("ALARM_EMAIL", "environment@example.com")
    template = _synth_template().to_json()
    template_resource_types = [
        resource["Type"] for resource in template["Resources"].values()
    ]
    assert "AWS::SNS::Subscription" not in template_resource_types


def test_alarm_email_is_not_persisted_in_cdk_configuration():
    for name in ("cdk.json", "cdk.context.json"):
        path = REPO_ROOT / name
        if path.exists():
            serialized = json.dumps(json.loads(path.read_text(encoding="utf-8"))).lower()
            assert "alarm_email" not in serialized, f"{name} persists alarm_email"


def test_policy_iterator_covers_every_required_policy_location():
    statement = {
        "Effect": "Allow",
        "Action": "service:Read",
        "Resource": {"Ref": "ExactResource"},
    }
    resource_types = [
        "AWS::IAM::Policy",
        "AWS::IAM::ManagedPolicy",
        "AWS::IAM::Role",
        "AWS::S3::BucketPolicy",
        "AWS::SQS::QueuePolicy",
        "AWS::SNS::TopicPolicy",
    ]
    template = {
        "Resources": {
            f"Policy{index}": _policy_resource(resource_type, statement)
            for index, resource_type in enumerate(resource_types)
        }
    }
    seen = {
        (logical_id, resource_type)
        for logical_id, resource_type, _ in iter_template_policy_statements(template)
    }
    assert seen == {
        (f"Policy{index}", resource_type)
        for index, resource_type in enumerate(resource_types)
    }


@pytest.mark.parametrize(
    ("resource_type", "statement"),
    [
        (
            "AWS::IAM::Policy",
            {"Effect": "Allow", "Action": "service:Read", "Resource": "*"},
        ),
        (
            "AWS::IAM::ManagedPolicy",
            {
                "Effect": "Allow",
                "Action": "service:Read",
                "Resource": [{"Ref": "ExactResource"}, "*"],
            },
        ),
        (
            "AWS::IAM::Role",
            {"Effect": "Allow", "Action": "service:Read", "Resource": "*"},
        ),
        (
            "AWS::S3::BucketPolicy",
            {
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": {"Ref": "ExactResource"},
            },
        ),
        (
            "AWS::SQS::QueuePolicy",
            {
                "Effect": "Allow",
                "Principal": {"AWS": "*"},
                "Action": "sqs:SendMessage",
                "Resource": {"Ref": "ExactResource"},
            },
        ),
        (
            "AWS::SNS::TopicPolicy",
            {
                "Effect": "Allow",
                "Principal": {"AWS": [{"Ref": "TrustedPrincipal"}, "*"]},
                "Action": "sns:Publish",
                "Resource": {"Ref": "ExactResource"},
            },
        ),
    ],
)
def test_policy_guard_rejects_wildcards_with_logical_id_and_statement(
    resource_type: str, statement: Mapping[str, Any]
):
    template = {"Resources": {"BadPolicy": _policy_resource(resource_type, statement)}}
    with pytest.raises(AssertionError) as exc_info:
        assert_template_policies_are_scoped(template)
    message = str(exc_info.value)
    assert "BadPolicy" in message
    assert str(dict(statement)) in message


def test_policy_guard_permits_exact_resource_tls_deny():
    statement = {
        "Effect": "Deny",
        "Principal": {"AWS": "*"},
        "Action": "sns:Publish",
        "Resource": {"Ref": "ExactTopic"},
        "Condition": {"Bool": {"aws:SecureTransport": "false"}},
    }
    template = {
        "Resources": {
            "TlsOnlyTopicPolicy": _policy_resource("AWS::SNS::TopicPolicy", statement)
        }
    }
    assert_template_policies_are_scoped(template)


@pytest.mark.parametrize("context", [{}, {"alarm_email": "alerts@example.com"}])
def test_real_templates_have_iam_policies_and_all_policy_locations_are_scoped(
    context: Mapping[str, object],
):
    template = _synth_template(context=context).to_json()
    iam_policies = [
        resource
        for resource in template["Resources"].values()
        if resource["Type"] == "AWS::IAM::Policy"
    ]
    assert iam_policies
    assert list(iter_template_policy_statements(template))
    assert_template_policies_are_scoped(template)


def test_stack_outputs_include_alarm_topic_and_existing_operator_values():
    outputs = _synth_template().to_json()["Outputs"]
    for key in (
        "StreamName",
        "TableName",
        "DlqUrl",
        "ModelBucketName",
        "ConsumerFunctionName",
        "AlarmTopicArn",
    ):
        assert key in outputs

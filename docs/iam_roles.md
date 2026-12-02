# IAM Roles and Policies

Each service runs under its own role. `<ACCOUNT_ID>` stands for the AWS account ID.

**Scope notes (reviewed after the project):**
- Wildcard resources that remain are mostly inside AWS-managed policies
  (`AWSGlueServiceRole`, ECS task execution) or on actions that do not support
  resource-level permissions (`ecr:GetAuthorizationToken`, `ec2:Describe*`,
  `cloudwatch:PutMetricData`).
- Narrowed after review: Secrets Manager access (only the Aurora credential
  secrets, `rds-db-credentials/*`) and `lambda:InvokeFunction` (only the
  ingestion function).
- Still broader than needed, left as a known limitation: the inline `glue:*`
  statement on the Glue role. A production setup would list the exact Glue
  actions and catalog/table ARNs.


## Roles Review

| # | Role Name | Purpose |
| :--- | :--- | :--- |
| 1 | `yn-API-call-function-2025-role-gca6yrb1` |  Data Ingestion via Lambda Function. |
| 2 | `YuliaEcsTaskExecutionRole` |  Data Ingestion via ECS Task. |
| 3 | `YuliaGlueRole` |  Glue Jobs and AWS services interactions. |
| 4 | `AWSGlueServiceRole-Crawler-Yulia` |  For Crawler. |
| 5 | `YuliaStepFunctions` |  Orchestration of the entire pipeline. |

---

## Detailed descriptions

### 1. Role: yn-API-call-function-2025-role-gca6yrb1
**Purpose:** Role for executing data Ingestion via Lambda Function.

<details>
<summary>Show JSON policies: AWSLambdaBasicExecutionRole</summary>

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "logs:CreateLogGroup",
      "Resource": "arn:aws:logs:us-east-1:<ACCOUNT_ID>:*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": [
        "arn:aws:logs:us-east-1:<ACCOUNT_ID>:log-group:/aws/lambda/yn-API-call-function-2025:*"
      ]
    }
  ]
}
```
</details>

<details>
 <summary>View Policy: LambdaS3PutObjectPolicy</summary>
        
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "VisualEditor0",
      "Effect": "Allow",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::yn-wheather-analytics-2025/raw/*"
    }
  ]
}
```

</details>

### 2. Role: YuliaEcsTaskExecutionRole
**Purpose:** Role for executing data Ingestion via ECS task.
<details> <summary>View Policy: AmazonECSTaskExecutionRolePolicy</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "ecr:GetAuthorizationToken",
                "ecr:BatchCheckLayerAvailability",
                "ecr:GetDownloadUrlForLayer",
                "ecr:BatchGetImage",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": "*"
        }
    ]
}
```
</details>
<details> <summary>View Policy: S3WritePolicyForDataIngestion</summary>

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::yn-wheather-analytics-2025/*"
    }
  ]
}
```
</details>

### 3. Role: YuliaGlueRole
**Purpose:** Role for running Glue Jobs and AWS services interactions within Glue.
<details> <summary>View Policy: AWSGlueServiceRole</summary>

```json

{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:*",
                "s3:GetBucketLocation",
                "s3:ListBucket",
                "s3:ListAllMyBuckets",
                "s3:GetBucketAcl",
                "ec2:DescribeVpcEndpoints",
                "ec2:DescribeRouteTables",
                "ec2:CreateNetworkInterface",
                "ec2:DeleteNetworkInterface",
                "ec2:DescribeNetworkInterfaces",
                "ec2:DescribeSecurityGroups",
                "ec2:DescribeSubnets",
                "ec2:DescribeVpcAttribute",
                "iam:ListRolePolicies",
                "iam:GetRole",
                "iam:GetRolePolicy",
                "cloudwatch:PutMetricData"
            ],
            "Resource": [
                "*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:CreateBucket"
            ],
            "Resource": [
                "arn:aws:s3:::aws-glue-*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject"
            ],
            "Resource": [
                "arn:aws:s3:::aws-glue-*/*",
                "arn:aws:s3:::*/*aws-glue-*/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject"
            ],
            "Resource": [
                "arn:aws:s3:::crawler-public*",
                "arn:aws:s3:::aws-glue-*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": [
                "arn:aws:logs:*:*:*:/aws-glue/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "ec2:CreateTags",
                "ec2:DeleteTags"
            ],
            "Condition": {
                "ForAllValues:StringEquals": {
                    "aws:TagKeys": [
                        "aws-glue-service-resource"
                    ]
                }
            },
            "Resource": [
                "arn:aws:ec2:*:*:network-interface/*",
                "arn:aws:ec2:*:*:security-group/*",
                "arn:aws:ec2:*:*:instance/*"
            ]
        }
    ]
}
```
</details>
<details> <summary>View Policy: AWSSecretsManagerClientReadOnlyAccess</summary>

```json

{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "SecretsManagerGetAndDescribeSecret",
            "Effect": "Allow",
            "Action": [
                "secretsmanager:GetSecretValue",
                "secretsmanager:DescribeSecret"
            ],
            "Resource": "arn:aws:secretsmanager:us-east-1:<ACCOUNT_ID>:secret:rds-db-credentials/*"
        },
        {
            "Sid": "KMSDecryptKey",
            "Effect": "Allow",
            "Action": [
                "kms:Decrypt"
            ],
            "Resource": "arn:aws:kms:*:*:key/*",
            "Condition": {
                "StringLike": {
                    "kms:EncryptionContext:SecretARN": "arn:aws:secretsmanager:us-east-1:<ACCOUNT_ID>:secret:rds-db-credentials/*",
                    "kms:ViaService": "secretsmanager.*.amazonaws.com"
                }
            }
        }
    ]
}
```
</details>

<details> <summary>View Policy: forLogs</summary>

```json

{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents",
        "logs:DescribeLogGroups",
        "logs:DescribeLogStreams"
      ],
      "Resource": [
        "arn:aws:logs:us-east-1:<ACCOUNT_ID>:log-group:/aws-glue/*",
        "arn:aws:logs:us-east-1:<ACCOUNT_ID>:log-group:/aws-glue/*:*"
      ]
    }
  ]
}
```
</details>

<details> <summary>View Policy: PassRoleForInteractiveSessions</summary>

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "iam:PassRole",
      "Resource": "arn:aws:iam::<ACCOUNT_ID>:role/YuliaGlueRole",
      "Condition": {
        "StringEquals": {
          "iam:PassedToService": "glue.amazonaws.com"
        }
      }
    }
  ]
}
```
</details>

<details> <summary>View Policy: Testing & VPC Permissions</summary>

```json

{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "glue:*",
        "ec2:CreateNetworkInterface",
        "ec2:DeleteNetworkInterface",
        "ec2:DescribeNetworkInterfaces",
        "ec2:DescribeVpcs",
        "ec2:DescribeSubnets",
        "ec2:DescribeSecurityGroups",
        "ec2:DescribeRouteTables",
        "ec2:CreateTags",
        "ec2:DeleteTags"
      ],
      "Resource": "*"
    }
  ]
}
```
</details>

<details> <summary>View Policy: writeToSpecificBuckets</summary>

```json

{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:ListBucket",
        "s3:PutObject",
        "s3:DeleteObject"
      ],
      "Resource": [
        "arn:aws:s3:::yn-wheather-analytics-2025",
        "arn:aws:s3:::yn-wheather-analytics-2025/*",
        "arn:aws:s3:::yn-wheather-analytics-2025/curated/*"
      ]
    }
  ]
}
```
</details>

### 4. Role: AWSGlueServiceRole-Crawler-Yulia
**Purpose:** For Crawrler.
<details> <summary>View Policy: AWSGlueServiceRole</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:*",
                "s3:GetBucketLocation",
                "s3:ListBucket",
                "s3:ListAllMyBuckets",
                "s3:GetBucketAcl",
                "ec2:DescribeVpcEndpoints",
                "ec2:DescribeRouteTables",
                "ec2:CreateNetworkInterface",
                "ec2:DeleteNetworkInterface",
                "ec2:DescribeNetworkInterfaces",
                "ec2:DescribeSecurityGroups",
                "ec2:DescribeSubnets",
                "ec2:DescribeVpcAttribute",
                "iam:ListRolePolicies",
                "iam:GetRole",
                "iam:GetRolePolicy",
                "cloudwatch:PutMetricData"
            ],
            "Resource": [
                "*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:CreateBucket"
            ],
            "Resource": [
                "arn:aws:s3:::aws-glue-*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject"
            ],
            "Resource": [
                "arn:aws:s3:::aws-glue-*/*",
                "arn:aws:s3:::*/*aws-glue-*/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject"
            ],
            "Resource": [
                "arn:aws:s3:::crawler-public*",
                "arn:aws:s3:::aws-glue-*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": [
                "arn:aws:logs:*:*:*:/aws-glue/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "ec2:CreateTags",
                "ec2:DeleteTags"
            ],
            "Condition": {
                "ForAllValues:StringEquals": {
                    "aws:TagKeys": [
                        "aws-glue-service-resource"
                    ]
                }
            },
            "Resource": [
                "arn:aws:ec2:*:*:network-interface/*",
                "arn:aws:ec2:*:*:security-group/*",
                "arn:aws:ec2:*:*:instance/*"
            ]
        }
    ]
}
```
</details>

<details> <summary>View Policy: AWSGlueServiceRole-Crawler-Yulia-EZCRC-s3Policy</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject"
            ],
            "Resource": [
                "arn:aws:s3:::yn-wheather-analytics-2025/curated/*"
            ],
            "Condition": {
                "StringEquals": {
                    "aws:ResourceAccount": "<ACCOUNT_ID>"
                }
            }
        }
    ]
}
```

</details>
        
### 5. Role: YuliaStepFunctions
**Purpose:** Role for orchestrating data pipeline.
<details> <summary>View Policy: AmazonECSTaskExecutionRolePolicy</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "ecr:GetAuthorizationToken",
                "ecr:BatchCheckLayerAvailability",
                "ecr:GetDownloadUrlForLayer",
                "ecr:BatchGetImage",
                "logs:CreateLogStream",
                "logs:PutLogEvents"
            ],
            "Resource": "*"
        }
    ]
}
```
</details>
<details> <summary>View Policy: AWSLambdaRole</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "lambda:InvokeFunction"
            ],
            "Resource": [
                "arn:aws:lambda:us-east-1:<ACCOUNT_ID>:function:yn-API-call-function-2025*"
            ]
        }
    ]
}
```
</details>
<details> <summary>View Policy: CloudWatch</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "VisualEditor0",
            "Effect": "Allow",
            "Action": [
                "logs:CreateLogStream",
                "logs:CreateLogGroup",
                "logs:PutLogEvents"
            ],
            "Resource": [
                "arn:aws:logs:us-east-1:<ACCOUNT_ID>:log-group:*:log-stream:*",
                "arn:aws:logs:us-east-1:<ACCOUNT_ID>:log-group:YuliaStepFunction:*"
            ]
        }
    ]
}
```
</details>
<details> <summary>View Policy: CrawlerGlueJobs</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "VisualEditor0",
            "Effect": "Allow",
            "Action": [
                "glue:GetCrawler",
                "glue:StartCrawler",
                "glue:StartJobRun",
                "glue:GetJobRun"
            ],
            "Resource": [
                "arn:aws:glue:*:<ACCOUNT_ID>:crawler/curated_data",
                "arn:aws:glue:*:<ACCOUNT_ID>:job/RawToCurated",
                "arn:aws:glue:*:<ACCOUNT_ID>:job/Aggregate & store_Iceberg",
                "arn:aws:glue:*:<ACCOUNT_ID>:job/UpsertToAurora"
            ]
        }
    ]
}
```
</details>
<details> <summary>View Policy: Events</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "events:PutTargets",
                "events:DescribeRule"
            ],
            "Resource": "arn:aws:events:us-east-1:<ACCOUNT_ID>:rule/*"
        },
        {
            "Effect": "Allow",
            "Action": "events:PutRule",
            "Resource": "arn:aws:events:us-east-1:<ACCOUNT_ID>:rule/*"
        }
    ]
}
```
</details>
<details> <summary>View Policy: forECS</summary>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": "iam:PassRole",
            "Resource": [
                "arn:aws:iam::<ACCOUNT_ID>:role/YuliaEcsTaskExecutionRole"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "ecs:RunTask",
                "ecs:StopTask",
                "ecs:DescribeTasks"
            ],
            "Resource": [
                "arn:aws:ecs:us-east-1:<ACCOUNT_ID>:task-definition/DataIngestionTask*",
                "arn:aws:ecs:us-east-1:<ACCOUNT_ID>:cluster/yulia-fargate-cluster",
                "arn:aws:ecs:us-east-1:<ACCOUNT_ID>:task/*"
            ]
        }
    ]
}
```

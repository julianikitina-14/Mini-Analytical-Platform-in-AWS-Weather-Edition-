Role #1: "yn-API-call-function-2025-role-gca6yrb1" -- role for executing data Ingestion via Lambda Function
        has policies: AWSLambdaBasicExecutionRole, LambdaS3PutObjectPolicy
Role #2: "YuliaEcsTaskExecutionRole" -- role for executing data ingestion via ECS Task
        has policies: AmazonECSTaskExecutionRolePolicy, S3WritePolicyForDataIngestion
Role #3: "YuliaGlueRole" -- role for running Glue Jobs accross needed AWS services
        has policies: AWSGlueServiceRole;
                      AWSSecretsManagerClientReadOnlyAccess;
                      forLogs: {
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

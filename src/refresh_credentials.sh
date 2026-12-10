# Refresh the S3 keys when they expire, after running the new Onyxia S3 profile script.
# Source it, don't run it, so the exports stay in your shell: source src/refresh_credentials.sh
for k in aws_access_key_id aws_secret_access_key aws_session_token; do
    export "${k^^}=$(aws configure get $k --profile default)"
done
duckdb -c "CREATE OR REPLACE PERSISTENT SECRET s3_onyxia_connection (TYPE s3,
    PROVIDER config, ENDPOINT getenv('AWS_S3_ENDPOINT'), REGION 'us-east-1',
    KEY_ID getenv('AWS_ACCESS_KEY_ID'), SECRET getenv('AWS_SECRET_ACCESS_KEY'),
    SESSION_TOKEN getenv('AWS_SESSION_TOKEN'), URL_STYLE 'path');"

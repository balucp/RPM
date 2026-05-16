# AWS Data Processing Backend

This repo contains the code for the data processing portion of the code in serverless architecture, for deployment into the AWS cloud service.

## Prerequisites 

- Install AWS CLI
`https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html` 

- Install AWS SAM CLI
`https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/install-sam-cli.html`

- Install Python 3.11
- Install `Black Formatter` to reformat code to adhere to PEP8.
- Install `Pylint` to check code quality.

## Running

- Under `main/respiree-data-api-service/configs/` folder, create a `secrets.py` file.

- Inside the file, include the following:
```
auth_login = {
    'username': '<username>',
    'password': '<password>'
}
```
The credentials will serve as the authentication for running the API calls. Remember to not commit this file into the repository. 

- Run the various `run_<function>.py` to test the individual APIs.

## Setting Up Auth Token Secret in AWS Secrets Manager for Gateway Ping Function

Before deploying, you must create a secret in AWS Secrets Manager for the server to server   authentication token and obtain its ARN.

### 1. Create a secret in AWS Secrets Manager:
- Navigate to the AWS Secrets Manager console.
- Create a new secret of type **Other type of secrets**.
- Add your secret key and value (e.g., `auth_token` and its value).
- Name the secret appropriately (e.g., `dev/server-to-server-secret`).

### 2. Obtain the ARN of the secret:
- Once the secret is created, go to the secret's details page.
- Copy the ARN 

### 3. Update `template.yaml` file:
The ARN of the secret will be automatically referenced in `mainGatewayPingFunction` properties

## Testing (Mock Environment)

- For test cases, invoke it via `pytest main/respiree-data-api-service/tests/run_aws_test.py`. In addition, the Jenkins build server will be executing this as well as part of the automated test process.

- For configuration of the Jenkins process, modify the `Jenkinsfile` directly.

## Testing (AWS Environment)
- Download test dataset
```
aws s3 cp s3://respiree-datasets/rpm_dp_test_data/test_data_57.zip .
```
- Unzip and place it under `./rpm_data_processing_backend/main/respiree-data-api-service/tests/unit/`
- Run command
```
pytest tests/unit -v
```
- If test dataset is updated, zip `test_data` and upload to AWS S3
```
aws s3 cp {filename}.zip s3://respiree-datasets/rpm_dp_test_data/ 
```
- Then, update the above command to download the latest test dataset

## Deployment into cloud

- Under `main/respiree-data-api-service/configs/apply_configs.sh`, change the `SETTINGS_FILE` and `TEMPLATE_FILE` settings to the stack and region you want to deploy into. After which execute the script, where it will replace the default sam templates to be pointing to the correct stack.

- In the command line, execute:
```
sam build && sam validate --lint
sam deploy
``` 
to commit the changes onto AWS.
- After deployment, run API Gatewayintegration test
```
pytest tests/integration -v
```

## License Scanning

### How It Works

The License Scanning workflow scans all installed Python packages and generates a report that includes package names, version, license types, and authors. The report is automatically uploaded as an artifact in GitHub Actions.

### How to Run the Workflow

The workflow runs automatically on:

- Every push to the dashboard-sg-dev branch
- Every pull request targeting the dashboard-sg-dev branch
- Manually via workflow dispatch

#### To trigger the workflow manually:

1. Go to the Actions tab in your GitHub repository.
2. Select License and Package Information from the workflow list.
3. Click Run workflow and choose the branch.

### Example Output

#### CSV Output (license_report.csv)

| Name              | Version | License                   | Author                  |
| ----------------- | ------- | ------------------------- | ----------------------- |
| `python-dotenv`   | 0.19.2  | BSD License               | Saurabh Kumar           |
| `requests`        | 2.32.2  | Apache Software License   | Kenneth Reitz           |
| `requests-mock`   | 1.12.1  | Apache Software License   | Jamie Lennox            |
| `starlette`       | 0.37.2  | BSD License               | Tom Christie            |

#### Markdown Output (pip-licenses --format=markdown)

```bash
 Name                Version     License                               Author
 python-dotenv       0.19.2      BSD License                           Saurabh Kumar                                                                                                       
 requests            2.32.2      Apache Software License               Kenneth Reitz                                                                                                        
 requests-mock       1.12.1      Apache Software License               Jamie Lennox 
 starlette           0.37.2      BSD License                           Tom Christie
```
After execution, the license report is available as an artifact in GitHub Actions under Summary > Artifacts > license-report.

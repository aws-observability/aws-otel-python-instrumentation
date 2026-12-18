locals {
  architecture = var.architecture == "x86_64" ? "amd64" : "arm64"
}

resource "aws_lambda_layer_version" "sdk_layer" {
  layer_name          = var.sdk_layer_name
  filename            = "${path.module}/../../src/build/aws-opentelemetry-python-layer.zip"
  compatible_runtimes = ["python3.10", "python3.11", "python3.12", "python3.13"]
  license_info        = "Apache-2.0"
  source_code_hash    = filebase64sha256("${path.module}/../../src/build/aws-opentelemetry-python-layer.zip")
}

module "test-function" {
  source  = "terraform-aws-modules/lambda/aws"

  architectures = compact([var.architecture])
  function_name = var.function_name
  handler       = "lambda_function.lambda_handler"
  runtime       = var.runtime

  create_package         = false
  local_existing_package = "${path.module}/../../sample-apps/build/function.zip"

  memory_size = 512
  timeout     = 30

  layers = compact([aws_lambda_layer_version.sdk_layer.arn])

  environment_variables = {
    AWS_LAMBDA_EXEC_WRAPPER = "/opt/otel-instrument"
  }

  tracing_mode = var.tracing_mode

  # Use a pre-provisioned execution role when lambda_role_arn is set; otherwise the
  # module creates the role and attaches the policies below.
  # When lambda_role_arn is set, nothing below is attached (policy_statements and the
  # aws_iam_role_policy_attachment resources are skipped), so the existing role must
  # already trust lambda.amazonaws.com and grant: s3:ListAllMyBuckets,
  # arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole, and
  # arn:aws:iam::aws:policy/AWSXRayDaemonWriteAccess (required for tracing_mode Active).
  create_role = var.lambda_role_arn == ""
  lambda_role = var.lambda_role_arn

  attach_policy_statements = true
  policy_statements = {
    s3 = {
      effect = "Allow"
      actions = [
        "s3:ListAllMyBuckets"
      ]
      resources = [
        "*"
      ]
    }
  }
}

module "api-gateway" {
  source = "../api-gateway-proxy"

  name                = var.function_name
  function_name       = module.test-function.lambda_function_name
  function_invoke_arn = module.test-function.lambda_function_invoke_arn
  enable_xray_tracing = true
}

resource "aws_iam_role_policy_attachment" "hello-lambda-cloudwatch" {
  count      = var.lambda_role_arn == "" ? 1 : 0
  role       = module.test-function.lambda_function_name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy_attachment" "test_xray" {
  count      = var.lambda_role_arn == "" ? 1 : 0
  role       = module.test-function.lambda_function_name
  policy_arn = "arn:aws:iam::aws:policy/AWSXRayDaemonWriteAccess"
}

variable "sdk_layer_name" {
  type        = string
  description = "Name of published SDK layer"
  default     = "AWSOpenTelemetryDistroPython"
}

variable "function_name" {
  type        = string
  description = "Name of sample app function / API gateway"
  default     = "aws-opentelemetry-distro-python"
}

variable "architecture" {
  type        = string
  description = "Lambda function architecture, either arm64 or x86_64"
  default     = "x86_64"
}

variable "runtime" {
  type        = string
  description = "Python runtime version used for sample Lambda Function"
  default     = "python3.13"
}

variable "tracing_mode" {
  type        = string
  description = "Lambda function tracing mode"
  default     = "Active"
}

variable "lambda_role_arn" {
  type        = string
  description = "ARN of an existing IAM role to use as the Lambda execution role. If empty, a new role is created. If set, no policies are attached, so the role must trust lambda.amazonaws.com and grant s3:ListAllMyBuckets, arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole, and arn:aws:iam::aws:policy/AWSXRayDaemonWriteAccess (required for tracing_mode Active)."
  default     = ""
}

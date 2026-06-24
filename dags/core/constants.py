from airflow.sdk import Variable

# ── Connection IDs ─────────────────────────────────────────────────────────────
DB_CONNECTION_ID      = "DB_CONNECTION_ID"
AWS_CONNECTION_ID     = "AWS_CONNECTION_ID"
EC2_SSH_CONNECTION_ID = "SSH_EC2"

# ── Static config ──────────────────────────────────────────────────────────────
REGION         = "us-west-2"
S3_BUCKET_NAME = "rts3.0"
OPENAI_MODEL   = "gpt-4o-mini"
MODEL_ID       = "anthropic.claude-3-haiku-20240307-v1:0"

# ── Instruction file names ─────────────────────────────────────────────────────
ASSESSOR_INSTRUCTION_FILE = "ASSESSOR_INSTRUCTIONS"
TAX_INSTRUCTION_FILE      = "TAX_INSTRUCTIONS"

# ── Phoenix instrumentation (module-level: required for tracer init) ──────────
PHOENIX_SERVER_URL   = Variable.get("PHOENIX_SERVER_URL", default="")
PHOENIX_PROJECT_NAME = Variable.get("PHOENIX_PROJECT_NAME", default="rts-package-engine")
PHOENIX_API_KEY      = Variable.get("PHOENIX_API_KEY", default=None)

# ── Dynamic variables ──────────────────────────────────────────────────────────
OPENAI_KEY         = Variable.get("OPEN_AI_SECRET_KEY", default="")
BEDROCK_ACCESS_KEY = Variable.get("BEDROCK_ACCESS_KEY", default="")
BEDROCK_SECRET_KEY = Variable.get("BEDROCK_SECRET_KEY", default="")

# ── BrightData proxy (Florida tax executor) ────────────────────────────────────
BRIGHTDATA_HOST     = Variable.get("BRIGHTDATA_HOST", default="")
BRIGHTDATA_PORT     = Variable.get("BRIGHTDATA_PORT", default="")
BRIGHTDATA_USERNAME = Variable.get("BRIGHTDATA_USERNAME", default="")
BRIGHTDATA_PASSWORD = Variable.get("BRIGHTDATA_PASSWORD", default="")

# ── Captcha solver ─────────────────────────────────────────────────────────────
CAPTCHA_SOLVER_API_KEY = Variable.get("CAPTCHA_SOLVER_API_KEY", default=None)

# ── Lazy getters — kept for backward compatibility ─────────────────────────────

def get_s3_bucket_prefix() -> str:
    return Variable.get("S3_BUCKET_PREFIX")

def get_openai_key() -> str:
    return Variable.get("OPEN_AI_SECRET_KEY")

def get_bedrock_access_key() -> str:
    return Variable.get("BEDROCK_ACCESS_KEY")

def get_bedrock_secret_key() -> str:
    return Variable.get("BEDROCK_SECRET_KEY")

import os
from dotenv import load_dotenv

load_dotenv()

# Hugging Face downloads the embedding model into HF_HOME. The service and cron run
# as edoptbot, whose home folder does not exist, so point it at a folder that user can
# write. Must be set before sentence_transformers is imported.
os.environ.setdefault(
    "HF_HOME",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "model_cache"),
)

# Claude API
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
CLAUDE_MODEL = "claude-sonnet-5"

# WordPress API
WP_API_BASE = os.getenv("WP_API_BASE", "https://edopt.org/wp-json/wp/v2")
WP_USER = os.getenv("WP_USER", "")
WP_APP_PASSWORD = os.getenv("WP_APP_PASSWORD", "")

# GenCourt SQL Server (credentials must be in .env)
GENCOURT_HOST = os.getenv("GENCOURT_HOST", "")
GENCOURT_PORT = int(os.getenv("GENCOURT_PORT", "1433"))
GENCOURT_USER = os.getenv("GENCOURT_USER", "")
GENCOURT_PASS = os.getenv("GENCOURT_PASS", "")
GENCOURT_DB = os.getenv("GENCOURT_DB", "")

# SQLite database
DATABASE_PATH = os.getenv("DATABASE_PATH", "edopt_chatbot.db")
DATABASE_URL = f"sqlite:///{DATABASE_PATH}"

# What providers say on their own websites (see provider_details.py). Off unless "on".
# The file comes from load_provider_details.py and is never committed.
PROVIDER_DETAILS = os.getenv("PROVIDER_DETAILS", "off").strip().lower() == "on"
PROVIDER_DETAILS_PATH = os.getenv(
    "PROVIDER_DETAILS_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "provider_details.json"),
)

# Embeddings
EMBEDDING_MODEL = "all-MiniLM-L6-v2"
EMBEDDING_DIMS = 384

# Server
PORT = int(os.getenv("PORT", "5012"))
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "https://edopt.org").split(",")

# Chat
MAX_HISTORY_TURNS = 15
MAX_TOKENS = 3072
# Per address, and per worker: the service runs two that count separately, so the real daily limit is
# between 100 and 200. The busiest address in 2026 sent 70 messages in a day, the next 23; a school or
# library shares one address.
RATE_LIMIT = "15/minute;100/day"
MAX_MESSAGE_CHARS = 4000  # the longest message in 2026 was 740
SESSION_TTL_HOURS = 24

"""
Configuration for the Genie Retry App.
Loads credentials from environment variables or a .env file.
"""
import os

try:
    from dotenv import load_dotenv
    # Try loading from local .env first, then Databricks workspace path
    loaded = load_dotenv()
    if not loaded:
        # Databricks notebook path convention
        workspace_env = "/Workspace/Users/" + os.getenv("USER", "") + "/genie-retry-app/.env"
        load_dotenv(workspace_env)
except ImportError:
    pass  # dotenv not available; rely on environment variables being set directly

# ---------------------------------------------------------------------------
# Timing configurations
# ---------------------------------------------------------------------------

DEFAULT_TIMING_CONFIG = {
    "base_delay": 1.0,          # Initial retry delay (seconds)
    "max_delay": 60.0,          # Max retry delay (seconds)
    "jitter": 1.0,              # Max random jitter added to retry delay (seconds)
    "initial_poll_interval": 7.0,  # How often to poll for completion (seconds)
    "max_poll_wait": 600.0,     # Total polling timeout (seconds)
    "poll_backoff_after": 120.0,   # Start backing off poll interval after this many seconds
}

TIMING_CONFIG_EARLY_BACKOFF = {
    "base_delay": 1.0,
    "max_delay": 60.0,
    "jitter": 1.0,
    "initial_poll_interval": 2.0,
    "max_poll_wait": 600.0,
    "poll_backoff_after": 5.0,  # Back off quickly — useful for testing
}

TIMING_CONFIG_EARLY_TIMEOUT = {
    "base_delay": 1.0,
    "max_delay": 60.0,
    "jitter": 1.0,
    "initial_poll_interval": 2.0,
    "max_poll_wait": 5.0,       # Short timeout — useful for testing
    "poll_backoff_after": 120.0,
}

TIMING_CONFIGS = {
    "default": DEFAULT_TIMING_CONFIG,
    "early_backoff": TIMING_CONFIG_EARLY_BACKOFF,
    "early_timeout": TIMING_CONFIG_EARLY_TIMEOUT,
}

# ---------------------------------------------------------------------------
# Credentials (loaded from environment)
# ---------------------------------------------------------------------------

WORKSPACE_URL = os.getenv("DATABRICKS_HOST", "")
PAT = os.getenv("DATABRICKS_TOKEN", "")
SPACE_ID = os.getenv("GENIE_SPACE_ID", "")

# ---------------------------------------------------------------------------
# Default stress test parameters
# ---------------------------------------------------------------------------

DEFAULT_STRESS_TEST_PARAMS = {
    "num_questions": 10,
    "time_frame_s": 30,
}

import os
import logging
from functools import wraps
import mlflow
from src.config import settings

logger = logging.getLogger("tracing")


def setup_observability():
    """Initializes MLflow tracking and autologging."""
    try:
        os.environ["MLFLOW_DISABLE_AGENT_HINT"] = "1"
        if settings.mlflow_local_only:
            os.makedirs("mlruns", exist_ok=True)
            os.environ["MLFLOW_ALLOW_FILE_STORE"] = "true"
            mlflow.set_tracking_uri("file:./mlruns")
            mlflow.set_experiment("databricks_self_healing_pipeline")
        else:
            mlflow.set_tracking_uri("databricks")
            # If using Databricks tracking, set appropriate experiment path if configured
            mlflow.set_experiment("/Users/nitinsrivastav2005@gmail.com/databricks_self_healing_pipeline")

        # Enable langchain autologging for LangGraph
        mlflow.langchain.autolog()
        logger.info("MLflow observability initialized successfully.")
    except Exception as e:
        logger.warning(f"Could not initialize MLflow autologging: {e}")


def trace_span(name: str):
    """Decorator to log a trace span in MLflow."""
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            try:
                with mlflow.start_span(name=name) as span:
                    span.set_attribute("function", func.__name__)
                    return func(*args, **kwargs)
            except Exception:
                # If MLflow active run / span context fails, execute silently
                return func(*args, **kwargs)
        return wrapper
    return decorator

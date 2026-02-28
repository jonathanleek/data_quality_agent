"""Custom exceptions for the Data Quality Agent."""


class DQAgentError(Exception):
    """Base exception for all dq-agent errors."""


class ConfigError(DQAgentError):
    """Invalid or missing configuration."""


class AuthError(DQAgentError):
    """Authentication/credential resolution failure."""


class AirflowAPIError(DQAgentError):
    """Airflow REST API call failure."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class OpenLineageError(DQAgentError):
    """OpenLineage data fetch failure."""


class AnalysisError(DQAgentError):
    """DAG analysis failure."""


class SQLExtractionError(DQAgentError):
    """SQL parsing or table extraction failure."""


class NormCalculationError(DQAgentError):
    """Norm computation failure."""


class InjectionError(DQAgentError):
    """Check injection failure."""


class CodeGenError(InjectionError):
    """Code generation failure."""


class ASTInjectionError(InjectionError):
    """AST-guided code insertion failure."""


class DeployError(DQAgentError):
    """Deployment failure."""


class ValidationError(DQAgentError):
    """Pre-deploy validation failure."""

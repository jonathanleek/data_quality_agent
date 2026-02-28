"""Python AST parser for Airflow DAG files.

Parses DAG files to extract operator instantiations, kwargs, and dependency chains
without importing Airflow.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

from dq_agent.analysis.operator_registry import lookup_operator, OPERATOR_REGISTRY
from dq_agent.analysis.sql_extractor import extract_tables
from dq_agent.exceptions import AnalysisError
from dq_agent.models import DAGProfile, DatasetProfile, TaskProfile, WarehouseType


class DAGFileParser:
    """Parses a single DAG file using Python AST."""

    def __init__(self, file_path: str | Path) -> None:
        self.file_path = Path(file_path)
        self._source: str = ""
        self._tree: ast.Module | None = None
        self._imports: dict[str, str] = {}  # alias -> full module path
        self._known_operators = set(OPERATOR_REGISTRY.keys())

    def parse(self) -> DAGProfile:
        """Parse the DAG file and return a profile."""
        try:
            self._source = self.file_path.read_text()
            self._tree = ast.parse(self._source, filename=str(self.file_path))
        except SyntaxError as e:
            raise AnalysisError(f"Syntax error in {self.file_path}: {e}") from e
        except OSError as e:
            raise AnalysisError(f"Cannot read {self.file_path}: {e}") from e

        self._collect_imports()

        dag_id = self._find_dag_id()
        tasks = self._find_tasks()
        dependencies = self._find_dependencies()

        # Apply dependencies to tasks
        task_map = {t.task_id: t for t in tasks}
        for upstream_id, downstream_id in dependencies:
            if upstream_id in task_map:
                task_map[upstream_id].downstream_task_ids.append(downstream_id)
            if downstream_id in task_map:
                task_map[downstream_id].upstream_task_ids.append(upstream_id)

        # Extract datasets from SQL in tasks
        datasets = self._extract_datasets(tasks)

        is_dynamic = self._detect_dynamic_dag()

        warnings: list[str] = []
        if is_dynamic:
            warnings.append("Dynamic DAG detected — analysis may be incomplete")

        return DAGProfile(
            dag_id=dag_id or self.file_path.stem,
            file_path=str(self.file_path),
            tasks=tasks,
            datasets=datasets,
            is_dynamic=is_dynamic,
            warnings=warnings,
        )

    def _collect_imports(self) -> None:
        """Collect import statements to resolve operator class names."""
        assert self._tree is not None
        for node in ast.walk(self._tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    name = alias.asname or alias.name
                    self._imports[name] = alias.name
            elif isinstance(node, ast.ImportFrom):
                module = node.module or ""
                for alias in node.names:
                    name = alias.asname or alias.name
                    self._imports[name] = f"{module}.{alias.name}"

    def _find_dag_id(self) -> str | None:
        """Find the DAG ID from DAG() instantiation or @dag decorator."""
        assert self._tree is not None
        for node in ast.walk(self._tree):
            # DAG('my_dag_id', ...)
            if isinstance(node, ast.Call):
                func = node.func
                if isinstance(func, ast.Name) and func.id == "DAG":
                    return self._extract_dag_id_from_call(node)
                if isinstance(func, ast.Attribute) and func.attr == "DAG":
                    return self._extract_dag_id_from_call(node)
            # @dag decorator
            if isinstance(node, ast.FunctionDef):
                for decorator in node.decorator_list:
                    if isinstance(decorator, ast.Name) and decorator.id == "dag":
                        return node.name
                    if isinstance(decorator, ast.Call):
                        dec_func = decorator.func
                        if isinstance(dec_func, ast.Name) and dec_func.id == "dag":
                            # Check for dag_id kwarg
                            for kw in decorator.keywords:
                                if kw.arg == "dag_id":
                                    return self._extract_string_value(kw.value)
                            return node.name
        return None

    def _extract_dag_id_from_call(self, node: ast.Call) -> str | None:
        """Extract dag_id from DAG() call."""
        # Positional first arg
        if node.args:
            return self._extract_string_value(node.args[0])
        # dag_id keyword
        for kw in node.keywords:
            if kw.arg == "dag_id":
                return self._extract_string_value(kw.value)
        return None

    def _find_tasks(self) -> list[TaskProfile]:
        """Find all operator instantiations in the DAG file.

        Also builds a mapping from variable names to task_ids for dependency resolution.
        """
        assert self._tree is not None
        tasks: list[TaskProfile] = []
        self._var_to_task_id: dict[str, str] = {}
        processed_calls: set[int] = set()  # Track processed Call node ids

        for node in ast.walk(self._tree):
            # Look for assignments: var = Operator(task_id="x", ...)
            if isinstance(node, ast.Assign) and len(node.targets) == 1:
                target = node.targets[0]
                if isinstance(target, ast.Name) and isinstance(node.value, ast.Call):
                    task_profile = self._try_parse_operator_call(node.value)
                    if task_profile:
                        self._var_to_task_id[target.id] = task_profile.task_id
                        tasks.append(task_profile)
                        processed_calls.add(id(node.value))
                        continue

            if not isinstance(node, ast.Call):
                continue
            if id(node) in processed_calls:
                continue

            task_profile = self._try_parse_operator_call(node)
            if task_profile:
                tasks.append(task_profile)
                processed_calls.add(id(node))

        return tasks

    def _try_parse_operator_call(self, node: ast.Call) -> TaskProfile | None:
        """Try to parse an AST Call node as an operator instantiation."""
        class_name = self._get_call_class_name(node)
        if class_name is None or class_name not in self._known_operators:
            return None

        op_info = lookup_operator(class_name)
        if op_info is None:
            return None

        kwargs = self._extract_kwargs(node)
        task_id = kwargs.get("task_id", "")
        if not task_id:
            return None

        sql = None
        if op_info.sql_param and op_info.sql_param in kwargs:
            sql_val = kwargs[op_info.sql_param]
            if isinstance(sql_val, str):
                sql = sql_val

        conn_id = kwargs.get(op_info.conn_id_param)

        return TaskProfile(
            task_id=task_id,
            operator_class=class_name,
            sql=sql,
            conn_id=conn_id if isinstance(conn_id, str) else None,
            warehouse_type=op_info.warehouse_type,
            extra_kwargs={
                k: v for k, v in kwargs.items()
                if k not in ("task_id", op_info.sql_param or "", op_info.conn_id_param)
                and isinstance(v, (str, int, float, bool))
            },
        )

    def _find_dependencies(self) -> list[tuple[str, str]]:
        """Find >> and << dependency chains between tasks.

        Handles chained expressions like `a >> b >> c` by flattening the
        chain into ordered pairs: (a, b), (b, c).
        Resolves variable names to task_ids using the map built during _find_tasks.
        """
        assert self._tree is not None
        deps: list[tuple[str, str]] = []
        var_map = getattr(self, "_var_to_task_id", {})

        # Find top-level >> expressions (Expr statements containing BinOp >>)
        for node in ast.walk(self._tree):
            if not isinstance(node, ast.Expr):
                continue
            if not isinstance(node.value, ast.BinOp):
                continue
            if not isinstance(node.value.op, (ast.RShift, ast.LShift)):
                continue

            # Flatten the chain
            chain = self._flatten_chain(node.value)
            if len(chain) < 2:
                continue

            # Resolve variable names to task_ids and create pairs
            for i in range(len(chain) - 1):
                for left_var in chain[i]:
                    left_id = var_map.get(left_var, left_var)
                    for right_var in chain[i + 1]:
                        right_id = var_map.get(right_var, right_var)
                        deps.append((left_id, right_id))

        return deps

    def _flatten_chain(self, node: ast.BinOp) -> list[list[str]]:
        """Flatten a chained >> expression into an ordered list of node groups.

        `a >> b >> c` becomes [[a], [b], [c]]
        `[a, b] >> c` becomes [[a, b], [c]]
        """
        if isinstance(node.op, ast.RShift):
            right_refs = self._extract_task_refs(node.right)
            if isinstance(node.left, ast.BinOp) and isinstance(node.left.op, ast.RShift):
                left_chain = self._flatten_chain(node.left)
                return left_chain + [right_refs]
            else:
                left_refs = self._extract_task_refs(node.left)
                return [left_refs, right_refs]
        elif isinstance(node.op, ast.LShift):
            # a << b means b >> a
            left_refs = self._extract_task_refs(node.left)
            right_refs = self._extract_task_refs(node.right)
            return [right_refs, left_refs]
        return []

    def _extract_task_refs(self, node: ast.expr) -> list[str]:
        """Extract task variable names from a dependency expression."""
        if isinstance(node, ast.Name):
            return [node.id]
        if isinstance(node, ast.List):
            names = []
            for elt in node.elts:
                names.extend(self._extract_task_refs(elt))
            return names
        return []

    def _extract_datasets(self, tasks: list[TaskProfile]) -> list[DatasetProfile]:
        """Extract dataset profiles from task SQL."""
        datasets: list[DatasetProfile] = []
        seen: set[str] = set()

        for task in tasks:
            if not task.sql:
                continue

            dialect_map = {
                WarehouseType.SNOWFLAKE: "snowflake",
                WarehouseType.BIGQUERY: "bigquery",
                WarehouseType.POSTGRES: "postgres",
                WarehouseType.REDSHIFT: "redshift",
            }
            dialect = dialect_map.get(task.warehouse_type)

            try:
                table_refs = extract_tables(task.sql, dialect=dialect)
            except Exception:
                continue

            for ref in table_refs:
                if ref.full_name in seen:
                    # Add task reference to existing dataset
                    for ds in datasets:
                        if ds.fully_qualified_name == ref.full_name:
                            if task.task_id not in ds.source_task_ids:
                                ds.source_task_ids.append(task.task_id)
                    continue

                seen.add(ref.full_name)
                datasets.append(DatasetProfile(
                    fully_qualified_name=ref.full_name,
                    database=ref.database,
                    schema_name=ref.schema,
                    table_name=ref.table,
                    warehouse_type=task.warehouse_type,
                    source_task_ids=[task.task_id],
                ))

        return datasets

    def _detect_dynamic_dag(self) -> bool:
        """Detect if the DAG uses dynamic generation patterns."""
        assert self._tree is not None
        for node in ast.walk(self._tree):
            # for loop at module level creating tasks
            if isinstance(node, ast.For):
                for child in ast.walk(node):
                    if isinstance(child, ast.Call):
                        class_name = self._get_call_class_name(child)
                        if class_name and class_name in self._known_operators:
                            return True
            # globals() or exec() usage
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                if node.func.id in ("globals", "exec", "eval"):
                    return True
        return False

    def _get_call_class_name(self, node: ast.Call) -> str | None:
        """Extract the class name from a Call node."""
        if isinstance(node.func, ast.Name):
            return node.func.id
        if isinstance(node.func, ast.Attribute):
            return node.func.attr
        return None

    def _extract_kwargs(self, node: ast.Call) -> dict[str, Any]:
        """Extract keyword arguments from a Call node as Python literals."""
        kwargs: dict[str, Any] = {}
        for kw in node.keywords:
            if kw.arg is None:
                continue
            value = self._extract_value(kw.value)
            if value is not None:
                kwargs[kw.arg] = value
        return kwargs

    def _extract_value(self, node: ast.expr) -> Any:
        """Try to extract a Python literal value from an AST node."""
        try:
            return ast.literal_eval(node)
        except (ValueError, TypeError):
            pass

        if isinstance(node, ast.Name):
            return f"${{{node.id}}}"
        if isinstance(node, ast.JoinedStr):
            return self._extract_fstring(node)
        return None

    @staticmethod
    def _extract_string_value(node: ast.expr) -> str | None:
        """Extract a string value from an AST node."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        return None

    @staticmethod
    def _extract_fstring(node: ast.JoinedStr) -> str:
        """Best-effort extraction of f-string content."""
        parts = []
        for value in node.values:
            if isinstance(value, ast.Constant):
                parts.append(str(value.value))
            else:
                parts.append("{...}")
        return "".join(parts)

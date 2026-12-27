# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0.
"""Pure compilation shared by buffered sync/async queries and exports."""

import copy
import re
import uuid
from contextvars import ContextVar
from contextlib import contextmanager
from functools import wraps, lru_cache
from typing import cast

from sqlalchemy.sql import visitors
from sqlalchemy import inspect, select
from sqlalchemy.exc import CompileError, InvalidRequestError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.elements import BindParameter, ClauseElement, ColumnClause, ColumnElement, Label, _anonymous_label
from sqlalchemy.sql.selectable import CTE, FromClause, Select, SelectBase
from sqlalchemy.sql.compiler import SQLCompiler, prefix_anon_map

from ._sql_literals import substitute_parameters
from ._telemetry import phase

_compilation = ContextVar('matrixone_statement_compilation', default=None)


def _same_value(left, right):
    if left is right:
        return True
    try:
        equal = left == right
        return equal if isinstance(equal, bool) else False
    except (TypeError, ValueError):
        return False


class _StatementBindings:
    def __init__(self):
        self.active = True
        self.definitions, self.ctes = {}, {}
        self.position = 0
        self.native_ctes = None
        self.anon_map = prefix_anon_map()
        self.dialect = None

    def prepare(self, bind, params):
        # Check each occurrence before SQLAlchemy collapses same-name binds
        # into one parameter. Only the value is shared, never the operator
        # (e.g. the empty-set expansion differs for IN and NOT IN).
        if hasattr(bind, '_matrixone_original_bind'):
            return bind
        if params and bind.key in params:
            bind = bind._with_value(params[bind.key], maintain_key=True, required=False)
        if bind.required:
            return bind  # Let SQLAlchemy report the missing public key.
        previous = self.definitions.get(bind.key)
        if previous is not None:
            original = previous._matrixone_original_bind
            if original is not bind and not self._compatible(original, bind):
                raise InvalidRequestError(
                    'Conflicting definitions for bind %r across query fragments; use unique names, '
                    'reuse one bind, or execute a full SQLAlchemy statement' % bind.key
                )

        # Private positional keys cannot collide with escaped user names
        # or the numbered suffixes SQLAlchemy generates for IN lists.
        prepared = bind._clone(maintain_key=True)
        prepared.key = f'p{self.position}'
        self.position += 1
        prepared._matrixone_original_bind = bind
        if bind.callable is not None:
            prepared.callable = previous.callable if previous is not None else lru_cache(maxsize=1)(bind.callable)
        self.definitions[bind.key] = prepared
        return prepared

    @staticmethod
    def _compatible(left, right):
        if left.type is not right.type:
            a, b = left.type._static_cache_key, right.type._static_cache_key
            if not (isinstance(a, tuple) and isinstance(b, tuple) and _same_value(a, b)):
                return False
        return (
            left.callable is right.callable
            and left.expanding == right.expanding
            and left.literal_execute == right.literal_execute
            and _same_value(left.value, right.value)
        )


def statement_compilation(function):
    """One lexical bind/CTE owner; nested builders share it, later builds do not."""

    @wraps(function)
    def run(*args, **kwargs):
        current = _compilation.get()
        if current is not None and current.active:
            # Nested SDK queries share bind values but own their WITH lists.
            previous, current.native_ctes = current.native_ctes, None
            try:
                return function(*args, **kwargs)
            finally:
                current.native_ctes = previous
        current = _StatementBindings()
        token = _compilation.set(current)
        try:
            return function(*args, **kwargs)
        finally:
            current.active = False
            current.definitions.clear()
            current.ctes.clear()
            current.native_ctes = current.anon_map = current.dialect = None
            _compilation.reset(token)

    return run


def compile_cte(cte):
    if isinstance(cte.query, str):
        return cte.query, []
    if not hasattr(cte.query, '_build_sql'):
        raise ValueError('CTE query must be a BaseMatrixOneQuery object or SQL string')
    scope = _compilation.get()
    if cte not in scope.ctes:
        scope.ctes[cte] = cte.query._build_sql()
    return scope.ctes[cte]


@contextmanager
def _extension_context():
    bindings = _compilation.get()
    token = _compilation.set(None)
    try:
        yield bindings
    finally:
        _compilation.reset(token)


def normalize_expression(expression):
    if not isinstance(expression, ClauseElement) and hasattr(expression, '__clause_element__'):
        with _extension_context():
            return expression.__clause_element__()
    return expression


def _compiler_boundary(function):
    """Keep compiler extension callbacks outside the enclosing builder scope."""

    @wraps(function)
    def run(*args, **kwargs):
        with _extension_context() as bindings:
            return function(*args, _bindings=bindings, **kwargs)

    return run


def buffer_result(result_type, result):
    """Retain the execution's type context before fetch closes its cursor."""
    context = getattr(result, 'context', None)
    cursor = getattr(result, 'cursor', None)
    description = getattr(cursor, 'description', None)
    # Keep names only. A blank table name (expressions or grouped columns)
    # differs from a driver that supplied no field descriptors at all.
    fields = getattr(getattr(cursor, '_result', None), 'fields', None)
    compiled = getattr(context, 'compiled', None)
    columns = list(result.keys())
    with phase('fetch'):
        buffered = result_type(columns, result.fetchall())
    buffered._matrixone_dialect = getattr(context, 'dialect', None)
    buffered._matrixone_description = description
    if isinstance(fields, (tuple, list)) and len(fields) == len(columns):
        buffered._matrixone_sources = tuple(
            (getattr(field, 'table_name', None), getattr(field, 'org_name', None)) for field in fields
        )
    buffered._matrixone_typed = bool(getattr(compiled, '_result_columns', ()))
    return buffered


def selectable_of(source):
    """Preserve aliases and derived sources instead of recovering their table."""
    inspected = inspect(source, raiseerr=False)
    if inspected is not None and hasattr(inspected, 'selectable'):
        return inspected.selectable
    return source if isinstance(source, FromClause) else None


def _cte_definition(source):
    while source._cte_alias is not None:
        source = source._cte_alias
    return source


def _cte_name(source, anon_map):
    name = source.name
    return name.apply_map(anon_map) if isinstance(name, _anonymous_label) else name


class _NativeWith(ClauseElement):
    """One ordered set of SQLAlchemy definitions for an SDK SELECT."""

    inherit_cache = False

    def __init__(self, sources):
        self.sources = dict.fromkeys(_cte_definition(s) for s in sources if isinstance(s, CTE))

    def add(self, source, params):
        if params:
            # SQLAlchemy compares shared CTEs by their definitions. Materialize
            # only their own overrides, including those of shared dependencies.
            consumed = {}

            def apply_value(bind):
                if bind.key in params:
                    bind.value = consumed[bind.key] = params[bind.key]
                    bind.required = False
                    bind.callable = None

            clone = visitors.cloned_traverse(source, {'maintain_key': True}, {'bindparam': apply_value})
            if consumed:
                # Preserve outer precedence over nested statement.params().
                clone.element = clone.element.params(consumed)
                source = clone
        self.sources[source] = None


@compiles(_NativeWith)
def _compile_native_with(clause, compiler, **kwargs):
    # Supply the outer SELECT scope without compiling the SDK's SELECT body.
    # SQLAlchemy resolves shared dependencies, recursion and bind order once.
    compiler.stack.append(compiler._default_stack_entry)
    try:
        for source in clause.sources:
            compiler.visit_cte(source)
        return compiler._render_cte_clause()
    finally:
        compiler.stack.pop()


def collect_native_ctes(sources):
    scope = _compilation.get()
    scope.native_ctes = _NativeWith(sources)
    return scope.native_ctes


def _cte_from(source, anon_map):
    from ._sql_literals import sql_identifier

    definition = _cte_definition(source)
    name = sql_identifier(_cte_name(definition, anon_map))
    if definition is not source:
        return f'{name} AS {sql_identifier(_cte_name(source, anon_map))}'
    return name


def compile_from(source):
    """FROM binds use the same processors and literal owner as expressions."""
    selectable = selectable_of(source)
    if isinstance(selectable, CTE):
        scope = _compilation.get()
        return _cte_from(selectable, scope.anon_map if scope is not None else prefix_anon_map())
    return compile_expression(source if selectable is None else selectable, asfrom=True)


def _invalid_alias_dependency(expression, owner):
    # Inspect the mapped expression before adaptation. A missing column may
    # resolve to any intermediate alias, not just the mapper's physical table.
    tables = owner.mapper.tables
    allowed = owner.selectable._from_objects
    adapter = owner._adapter
    pending = [(expression, None)]
    while pending:
        node, scope = pending.pop()
        if isinstance(node, ColumnClause):
            if node.table is None:
                continue
            target = adapter.columns[node]
            if node.table not in tables:
                # A name match alone cannot move a lookup column to the owner.
                if target.table in allowed and not target.shares_lineage(node):
                    return True
                continue
            if scope is not None and not scope._auto_correlate:
                if scope._correlate_except is not None:
                    if node.table in scope._correlate_except:
                        continue
                elif node.table not in scope._correlate:
                    continue
                elif adapter.columns[node.table] not in allowed:
                    # Explicit correlation adapts the FROM separately from its columns.
                    return True
            if target.table not in allowed:
                return True
        elif isinstance(node, Select):
            # Correlation is local to each SELECT. An inner SELECT can
            # explicitly reference an ancestor past a local correlate(None).
            pending.extend((child, node) for child in node.get_children())
        elif not isinstance(node, FromClause) or isinstance(node, ColumnElement):
            pending.extend((child, scope) for child in node.get_children())
    return False


def mapped_label(field):
    """Resolve a mapped property even when an explicit label dropped its ORM key."""
    owner = field._annotations.get('parententity')
    if owner is None:
        owner = field._propagate_attrs.get('plugin_subject')
    if not hasattr(owner, 'mapper'):
        return None, None
    columns = owner.mapper.columns
    mapped = columns.get(field._annotations.get('proxy_key'))
    if mapped is None:
        mapped = columns.corresponding_column(field)
    return owner, mapped


def _mapped_owners(expression):
    """Visit every outer ORM operand. A SELECT owns its own column references."""
    pending = [expression]
    while pending:
        node = pending.pop()
        if isinstance(node, SelectBase) or (isinstance(node, FromClause) and not isinstance(node, ColumnElement)):
            continue
        if isinstance(node, Label):
            owner, mapped = mapped_label(node)
            if mapped is not None:
                # A mapped property is one operand even when its SQL is a
                # correlated scalar SELECT or has been relabeled on an alias.
                yield owner.entity
                continue
        else:
            owner = node._annotations.get('parententity')
            if hasattr(owner, 'mapper'):
                yield owner.entity
        pending.extend(node.get_children())


def outer_scope(expressions):
    """Keep SQL sources and mapped owners distinct even when they share a table."""
    sources, owners = {}, {}
    for expression in expressions:
        if not isinstance(expression, ClauseElement):
            continue
        for source in expression._from_objects:
            sources.setdefault(source._deannotate(), source)
        for entity in _mapped_owners(expression):
            owners[entity] = None
    # A mapped scalar subquery has an owner but no outer FROM of its own.
    for entity in owners:
        source = selectable_of(entity)
        sources.setdefault(source._deannotate(), source)
    return tuple(sources.values()), tuple(owners)


def validate_alias_field(field):
    if isinstance(field, Label):
        owner, mapped = mapped_label(field)
        column = field.element
    else:
        owner = field._annotations.get('parententity')
        mapped = column = field
    if mapped is None or not getattr(owner, 'is_aliased_class', False):
        return

    if isinstance(column, ColumnClause):
        # Materialized outputs need no original inputs, even after a CTE rename.
        if column.table is None or column.table in owner.selectable._from_objects:
            return
        if isinstance(field, Label) and owner.selectable.corresponding_column(column) is not None:
            return
    elif not _invalid_alias_dependency(mapped, owner):
        return
    name = field._annotations.get('proxy_key', field.name)
    raise ValueError(f'{name} is unavailable on the query source')


def adapt_expression(expression, source, target):
    if source is None or target is None or source is target:
        return expression
    original = source._deannotate()

    def replace(element):
        if isinstance(element, BindParameter):
            # Our own column adaptation must not regenerate unique bind keys.
            return element
        # Explicit correlate/correlate_except also contain annotated FROMs.
        if isinstance(element, FromClause) and element._deannotate() is original:
            return target
        if isinstance(element, CTE):
            # A separate WITH definition owns its sources and identity.
            return element
        if isinstance(element, Label):
            validate_alias_field(element)
        table = getattr(element, 'table', None)
        if table is not None and table._deannotate() is original:
            # Replacement columns no longer carry the original ORM owner.
            validate_alias_field(element)
            return target.corresponding_column(element)
        return None

    return visitors.replacement_traverse(expression, {}, replace)


class _ExpressionCapture(ColumnElement):
    """Compile one fragment while SQLAlchemy owns its enclosing SELECT stack."""

    inherit_cache = False

    def __init__(self, expression, projection):
        self.fragment, self.projection = expression, projection
        marker = 'matrixone_expression_' + uuid.uuid4().hex
        self.start, self.end = '/*' + marker + '_start*/', '/*' + marker + '_end*/'


@compiles(_ExpressionCapture)
def _capture_expression(element, compiler, **kwargs):
    compiler._matrixone_capture_active = True
    try:
        # Do not inherit the wrapper label's within_label_clause flag.
        sql = compiler.process(element.fragment, within_columns_clause=element.projection)
        return element.start + sql + element.end
    finally:
        compiler._matrixone_capture_active = False


def render_fragment(sql, params=()):
    """Consume only this fragment's values, respecting SQL lexical boundaries."""
    if '\\' in sql:
        raise ValueError('Raw builder SQL containing backslashes is SQL-mode ambiguous; bind values instead')
    return substitute_parameters(sql, params)


class _ExpressionCompilerMixin:
    def __init__(self, *args, _matrixone_bindings=None, _matrixone_capture_active=True, **kwargs):
        self._matrixone_bindings = _matrixone_bindings
        self._matrixone_capture_active = _matrixone_capture_active
        self._matrixone_ctes = (
            _matrixone_bindings.native_ctes
            if not _matrixone_capture_active and _matrixone_bindings is not None
            else None
        )
        super().__init__(*args, **kwargs)

    def process(self, obj, **kwargs):
        # SQLAlchemy creates a new name allocator for each fragment compiler.
        # Projection, FROM and ON must agree on names for the same aliases.
        bindings = self._matrixone_bindings
        if bindings is not None:
            self.anon_map = bindings.anon_map
        return super().process(obj, **kwargs)

    def visit_cte(self, cte, asfrom=False, **kwargs):
        if self._matrixone_ctes is None:
            return super().visit_cte(cte, asfrom=asfrom, **kwargs)

        # An alias names a FROM reference, never a new WITH definition.
        source = _cte_definition(cte)
        if self._local_cte(source, kwargs.get('cte_opts')):
            super().visit_cte(source, **kwargs)
        else:
            self._matrixone_ctes.add(source, getattr(self, '_collected_params', None))
        return _cte_from(cte, self.anon_map) if asfrom else None

    def _local_cte(self, source, options):
        # SQLAlchemy owns nested scopes. nest_here is supplied only on the
        # declaration; subsequent references inherit the compiler's binding.
        if self.ctes is not None and source._get_reference_cte() in self.level_name_by_cte:
            return True
        if options is not None and options.nesting:
            return True
        return source.nesting and source not in self._matrixone_ctes.sources

    def visit_label(self, label, **kwargs):
        if isinstance(label, Label):
            validate_alias_field(label)
        return super().visit_label(label, **kwargs)

    def visit_column(self, column, **kwargs):
        validate_alias_field(column)
        return super().visit_column(column, **kwargs)

    def visit_bindparam(self, bindparam, **kwargs):
        if not self._matrixone_capture_active:
            return 'NULL'
        if self._matrixone_bindings is not None and self._matrixone_bindings.active:
            bindparam = self._matrixone_bindings.prepare(bindparam, getattr(self, '_collected_params', None))
        return super().visit_bindparam(bindparam, **kwargs)

    def visit_select(self, select_stmt, **kwargs):
        if (
            self._matrixone_ctes is not None
            and self.stack
            and self.positiontup is not None
            and 'visiting_cte' not in kwargs
        ):
            # SQLAlchemy 1.4 places WITH binds by nesting depth, which cannot
            # distinguish sibling SELECTs. Collect each body after its own WITH.
            previous, self.positiontup = self.positiontup, []
            body = []
            target = kwargs.pop('positional_names', previous)
            try:
                sql = super().visit_select(select_stmt, positional_names=body, **kwargs)
                target.extend(self.positiontup)
                target.extend(body)
                return sql
            finally:
                self.positiontup = previous
        return super().visit_select(select_stmt, **kwargs)


def _scope_params(visit):
    """Limit SQLAlchemy 2.1 statement overrides to their own subtree."""

    @wraps(visit)
    def scoped(self, statement, *args, **kwargs):
        if self._matrixone_bindings is None or not getattr(statement, '_params', None):
            return visit(self, statement, *args, **kwargs)
        previous = self._collected_params
        try:
            return visit(self, statement, *args, **kwargs)
        finally:
            self._collected_params = previous

    return scoped


@lru_cache(maxsize=16)
def _expression_compiler(base):
    # Cache immutable backend adapters only, never a query, engine or bindings.
    cls = type('MatrixOneExpression_' + base.__name__, (_ExpressionCompilerMixin, base), {})
    if hasattr(base, '_add_to_params'):
        for kind in ('select', 'compound_select', 'textual_select', 'textclause', 'function', 'tstring'):
            name = 'visit_' + kind
            setattr(cls, name, _scope_params(getattr(cls, name)))
    return cls


def _fragment_dialect(dialect, bindings):
    # One default dialect per statement keeps SQLAlchemy's processor cache
    # local to the statement and avoids rebuilding it for each fragment.
    if dialect is None:
        if bindings is not None and bindings.dialect is not None:
            return bindings.dialect
        from .sqlalchemy_ext.dialect import MatrixOneDialect

        dialect = MatrixOneDialect(paramstyle='qmark')
        if bindings is not None:
            bindings.dialect = dialect
    else:
        # Preserve caller-supplied types without changing the engine dialect.
        dialect = copy.copy(dialect)
        dialect.paramstyle = 'qmark'
        dialect.positional = True
        dialect.identifier_preparer = dialect.preparer(dialect)
    dialect.statement_compiler = _expression_compiler(dialect.statement_compiler)
    return dialect


@_compiler_boundary
def compile_expression(
    expression,
    model=None,
    alias=None,
    projection=False,
    compiler_dialect=None,
    *,
    outer_froms=(),
    source=None,
    target=None,
    asfrom=False,
    _bindings=None,
):
    expression = normalize_expression(expression)
    if not isinstance(expression, ClauseElement):
        return str(expression.compile(compile_kwargs={'literal_binds': True}))
    if source is None:
        source = selectable_of(model)
    if target is None and alias and source is not None:
        target = source.alias(alias)
    expression = adapt_expression(expression, source, target)
    compiler_dialect = _fragment_dialect(compiler_dialect, _bindings)
    contextual = outer_froms and any(isinstance(node, SelectBase) for node in visitors.iterate(expression))
    # Only a top-level label can emit AS. Propagating this flag through
    # arithmetic or function arguments would label their operands as well.
    projection = projection and isinstance(expression, Label)
    capture = _ExpressionCapture(expression, projection) if contextual else None
    statement = select(capture).select_from(*outer_froms) if capture is not None else expression
    compiled = cast(
        SQLCompiler,
        ClauseElement.compile(
            statement,
            dialect=compiler_dialect,
            compile_kwargs={'within_columns_clause': projection, 'asfrom': asfrom},
            _matrixone_bindings=_bindings,
            _matrixone_capture_active=capture is None,
        ),
    )
    if capture is not None and compiled.ctes:
        # Dropping a WITH from the wrapper can redirect a mutation to a
        # physical table with the same name.
        raise ValueError('Cannot discard a CTE definition outside the captured expression')
    # Use the execution expansion result directly. Debug rendering rewrites
    # compiler state and can lose callable or tuple values on SQLAlchemy 1.4.
    parameters = compiled.construct_params(escape_names=False)
    processors = compiled._bind_processors
    sql, positions = str(compiled), compiled.positiontup
    if compiled.post_compile_params or compiled.literal_execute_params:
        expanded = compiled._process_parameters_for_postcompile(parameters)
        sql, positions = expanded.statement, expanded.positiontup
        processors = {**processors, **expanded.processors}
    values = []
    for key in positions or ():
        value = parameters[key]
        processor = processors.get(key)
        if processor is not None:
            if not callable(processor):
                raise ValueError('Unexpanded composite SQL parameter')
            value = processor(value)
        values.append(value)
    sql = substitute_parameters(sql, values)
    if capture is not None:
        if sql.count(capture.start) != 1 or sql.count(capture.end) != 1:
            raise ValueError('Ambiguous contextual SQL expression capture')
        sql = sql.split(capture.start, 1)[1].split(capture.end, 1)[0]
    return sql


def compile_predicate(condition, params=(), model=None, alias=None, **context):
    if hasattr(condition, 'compile'):
        if params:
            raise ValueError('SQLAlchemy expressions carry their own parameters')
        if hasattr(condition, 'compile_for_query'):
            return condition.compile_for_query(model, alias)
        return compile_expression(condition, model, alias, **context)
    return render_fragment(str(condition), params)


def render_limit_clause(limit, offset):
    """Older MatrixOne/MySQL grammar requires LIMIT whenever OFFSET is present."""
    if limit is None and offset is not None:
        limit = 18446744073709551615  # MySQL's unlimited unsigned row count.
    return f'LIMIT {limit}' if limit is not None else ''


def conjoin_conditions(conditions):
    """Preserve OR/XOR grouping when chained predicates are combined with AND."""
    if len(conditions) > 1:
        conditions = ['(' + c + ')' if re.search(r'\b(?:OR|XOR)\b', c, re.IGNORECASE) else c for c in conditions]
    return ' AND '.join(conditions)

"""Keep source-only delete signals separate from the target schema and values."""

from numbers import Integral

from sqlalchemy import Boolean, Column, Integer, Numeric, SmallInteger, String, and_, case, cast, func, types

INVALID = -1


def prepare_source(merge):
    from .dbmerge import IncorrectDataError

    name = merge.delete_signal_field
    if name not in merge.data_fields and (merge.source_table is not None or merge.total_row_count):
        raise IncorrectDataError(f'delete_signal_field {name!r} is missing from the source.')
    merge.data_fields.pop(name, None)
    if merge.source_table is not None:
        field = next(c for c in merge.source_table.c if c.name == name)
        kind = field.type
        if isinstance(kind, (Boolean, Integer, types.NullType)):
            return
        if isinstance(kind, Numeric) and (kind.scale == 0 or merge.dialect_name == 'oracle' and kind.scale is None):
            return
        if hook := merge._dialect_hook('is_delete_signal_type'):
            if hook(kind):
                return
        raise IncorrectDataError(f'delete_signal_field {name!r} must be a Boolean or Integer source column.')


def invalid_value(name):
    from .dbmerge import IncorrectDataError

    return IncorrectDataError(f'delete_signal_field {name!r} accepts only True, False, 1, 0 or NULL.')


def staging_column(name, kind=None):
    # All backends use a normalized integer, not truthiness or implicit casts in DELETE.
    return Column(name, SmallInteger() if kind is None else kind, nullable=False)


def python_values(merge, begin, end):
    from ._chunks import column_values

    name = merge.delete_signal_field
    values = []
    for value in column_values(merge, name, begin, end):
        if value is None:
            values.append(0)
        elif isinstance(value, (bool, Integral)) and value in (0, 1):
            values.append(int(value))
        else:
            raise invalid_value(name)
    return values


def source_projection(merge, fields):
    columns = [fields[name] for name in merge.data_fields]
    if merge.delete_signal_field is not None:
        columns.append(_sql_value(merge, fields[merge.delete_signal_field]))
    return columns


def _sql_value(merge, field):
    # Never cast the input directly to an integer: some databases round decimals
    # and accept numeric strings. Preserve invalid inputs as a sentinel in staging.
    dialect = merge.dialect_name
    if dialect == 'clickhousedb':
        value = func.lower(func.toString(field))
    else:
        value = func.lower(cast(field, String(32)))

    is_one, is_zero = value.in_(('1', 'true')), value.in_(('0', 'false'))
    # SQL text can lack SQLAlchemy type metadata, and SQLite columns can hold
    # values of a different type from their declaration. Check types at runtime.
    if dialect == 'sqlite':
        supported = func.typeof(field) == 'integer'
    elif dialect in ('postgresql', 'cockroachdb'):
        supported = cast(func.pg_typeof(field), String(32)).in_(
            ('boolean', 'smallint', 'integer', 'bigint', 'numeric'))
    elif dialect == 'duckdb':
        kind = func.typeof(field)
        supported = (kind.in_(('BOOLEAN', 'TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT',
                               'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'UHUGEINT'))
                     | kind.like('DECIMAL(%,0)'))
    elif dialect in ('mysql', 'mariadb'):
        supported = func.json_type(func.json_extract(func.json_array(field), '$[0]')).in_(
            ('INTEGER', 'UNSIGNED INTEGER', 'BOOLEAN'))
    elif dialect == 'mssql' and isinstance(field.type, types.NullType):
        from sqlalchemy.dialects.mssql import SQL_VARIANT

        supported = cast(func.sql_variant_property(cast(field, SQL_VARIANT()), 'BaseType'), String(32)).in_(
            ('bit', 'tinyint', 'smallint', 'int', 'bigint'))
    elif dialect == 'oracle' and isinstance(field.type, types.NullType):
        supported = func.dump(field).like('Typ=2 %')
    else:
        supported = None

    if supported is not None:
        is_one, is_zero = and_(supported, is_one), and_(supported, is_zero)
    return case((field.is_(None), 0), (is_one, 1), (is_zero, 0), else_=INVALID)
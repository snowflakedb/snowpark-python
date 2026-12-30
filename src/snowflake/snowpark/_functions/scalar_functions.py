#!/usr/bin/env python3
#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#
from typing import Optional, Union

from snowflake.snowpark._internal.type_utils import ColumnOrName
from snowflake.snowpark._internal.utils import publicapi
from snowflake.snowpark.column import (
    Column,
    _to_col_if_str,
    _to_col_if_str_or_int,
)
from snowflake.snowpark._functions.general_functions import (
    builtin,
    lit,
)


@publicapi
def all_user_names(_emit_ast: bool = True) -> Column:
    """
    Returns a list of all user names in the current account.

    Example::

        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(all_user_names()).collect()
        >>> assert result[0]['ALL_USER_NAMES()'] is not None
        >>> assert isinstance(result[0]['ALL_USER_NAMES()'], str)
    """
    return builtin("all_user_names", _emit_ast=_emit_ast)()


@publicapi
def current_account_name(_emit_ast: bool = True) -> Column:
    """Returns the name of the account used in the current session.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_account_name()).collect()
        >>> assert result[0]['CURRENT_ACCOUNT_NAME()'] is not None
    """
    return builtin("current_account_name", _emit_ast=_emit_ast)()


@publicapi
def current_ip_address(_emit_ast: bool = True) -> Column:
    """
    Returns the IP address of the client that submitted the current SQL statement.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_ip_address()).collect()
        >>> assert result[0]['CURRENT_IP_ADDRESS()'] is not None
    """
    return builtin("current_ip_address", _emit_ast=_emit_ast)()


@publicapi
def current_role_type(_emit_ast: bool = True) -> Column:
    """Returns the type of the role in use for the current session.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_role_type()).collect()
        >>> assert result[0]['CURRENT_ROLE_TYPE()'] is not None
    """
    return builtin("current_role_type", _emit_ast=_emit_ast)()


@publicapi
def current_secondary_roles(_emit_ast: bool = True) -> Column:
    """Returns a JSON string that lists all secondary roles granted to the current user.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_secondary_roles()).collect()
        >>> assert result[0]['CURRENT_SECONDARY_ROLES()'] is not None
    """
    return builtin("current_secondary_roles", _emit_ast=_emit_ast)()


@publicapi
def current_client(_emit_ast: bool = True) -> Column:
    """
    Returns the name of the client application used to connect to Snowflake.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_client()).collect()
        >>> assert result[0]['CURRENT_CLIENT()'] is not None
    """
    return builtin("current_client", _emit_ast=_emit_ast)()


@publicapi
def current_organization_name(_emit_ast: bool = True) -> Column:
    """Returns the name of the organization for the account where the current user is logged in.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_organization_name()).collect()
        >>> assert result[0]['CURRENT_ORGANIZATION_NAME()'] is not None
    """
    return builtin("current_organization_name", _emit_ast=_emit_ast)()


@publicapi
def current_organization_user(_emit_ast: bool = True) -> Column:
    """
    Returns the name of the organization user currently logged into the system.

    Example:
        >>> result = session.create_dataframe([1]).select(current_organization_user().alias('RESULT')).collect()
        >>> assert result[0]['RESULT'] == None
    """
    return builtin("current_organization_user", _emit_ast=_emit_ast)()


@publicapi
def current_transaction(_emit_ast: bool = True) -> Column:
    """
    Returns the current transaction ID for the session, or NULL if no transaction is active.

    Example:
        >>> # Return result is tied to session, so we only test if the result exists
        >>> result = session.create_dataframe([1]).select(current_transaction()).collect()
        >>> assert result[0]['CURRENT_TRANSACTION()'] is None or isinstance(result[0]['CURRENT_TRANSACTION()'], str)
    """
    return builtin("current_transaction", _emit_ast=_emit_ast)()


@publicapi
def bitand_agg(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the bitwise AND of all non-NULL records in a group. If all records inside a group are NULL, returns NULL.

    Example::

        >>> df = session.create_dataframe([[15], [26], [12], [14], [8]], schema=["a"])
        >>> df.select(bitand_agg("a")).collect()
        [Row(BITAND_AGG("A")=8)]
    """
    c = _to_col_if_str(expr, "bitand_agg")
    return builtin("bitand_agg", _emit_ast=_emit_ast)(c)


@publicapi
def bitor_agg(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the bitwise OR of all non-NULL records in a group. If all records inside a group are NULL, a NULL is returned.

    Example::

        >>> df = session.create_dataframe([[15], [26], [12], [14], [8]], schema=["a"])
        >>> df.select(bitor_agg("a").alias("result")).collect()
        [Row(RESULT=31)]
    """
    c = _to_col_if_str(expr, "bitor_agg")
    return builtin("bitor_agg", _emit_ast=_emit_ast)(c)


@publicapi
def bitxor_agg(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the bitwise XOR of all non-NULL records in a group. If all records inside a group are NULL, the function returns NULL.

    Example::

        >>> df = session.create_dataframe([[15], [26], [12]], schema=["a"])
        >>> df.select(bitxor_agg("a")).collect()
        [Row(BITXOR_AGG("A")=25)]
    """
    c = _to_col_if_str(expr, "bitxor_agg")
    return builtin("bitxor_agg", _emit_ast=_emit_ast)(c)


@publicapi
def bitand(
    expr1: ColumnOrName,
    expr2: ColumnOrName,
    padside: Optional[str] = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the bitwise AND of two numeric expressions.

    Args:
        expr1: The first numeric expression.
        expr2: The second numeric expression.
        padside: Optional padding side parameter.

    Example::

        >>> df = session.create_dataframe([[1, 1], [2, 4], [16, 24]], schema=["a", "b"])
        >>> df.select(bitand("a", "b").alias("result")).collect()
        [Row(RESULT=1), Row(RESULT=0), Row(RESULT=16)]

    Additional Example with padside parameter::
        >>> from snowflake.snowpark.functions import to_binary
        >>> df = session.create_dataframe([['1010', '1011']], schema=["a", "b"])
        >>> result = df.select(bitand(to_binary("a"), to_binary("b"), padside="LEFT").alias("RESULT")).collect()
        >>> expected = b'\x10\x10'
        >>> actual = result[0]["RESULT"]
        >>> assert  isinstance(actual, bytearray)
        >>> assert actual == expected
    """
    c1 = _to_col_if_str(expr1, "bitand")
    c2 = _to_col_if_str(expr2, "bitand")

    if padside is not None:
        return builtin("bitand", _emit_ast=_emit_ast)(c1, c2, padside)
    else:
        return builtin("bitand", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def bitor(
    expr1: ColumnOrName,
    expr2: ColumnOrName,
    padside: Optional[str] = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the bitwise OR of two numeric expressions.

    Args:
        expr1: The first numeric expression.
        expr2: The second numeric expression.
        padside: Optional padding side parameter.

    Example::

        >>> df = session.create_dataframe([[1, 1], [2, 4], [16, 24]], schema=["a", "b"])
        >>> df.select(bitor("a", "b")).collect()
        [Row(BITOR("A", "B")=1), Row(BITOR("A", "B")=6), Row(BITOR("A", "B")=24)]

    Additional Example with padside parameter::
        >>> from snowflake.snowpark.functions import to_binary
        >>> df = session.create_dataframe([['1010', '1011']], schema=["a", "b"])
        >>> result = df.select(bitor(to_binary("a"), to_binary("b"), padside="LEFT").alias("RESULT")).collect()
        >>> expected = b'\x10\x11'
        >>> actual = result[0]["RESULT"]
        >>> assert  isinstance(actual, bytearray)
        >>> assert actual == expected
    """
    c1 = _to_col_if_str(expr1, "bitor")
    c2 = _to_col_if_str(expr2, "bitor")
    if padside is not None:
        return builtin("bitor", _emit_ast=_emit_ast)(c1, c2, padside)
    else:
        return builtin("bitor", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def bitxor(
    expr1: ColumnOrName,
    expr2: ColumnOrName,
    padside: Optional[str] = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the bitwise XOR of two numeric expressions.

    Args:
        expr1: The first numeric expression.
        expr2: The second numeric expression.
        padside: Optional padding side specification.

    Example::

        >>> df = session.create_dataframe([[1, 1], [2, 4], [4, 2], [16, 24]], schema=["bit1", "bit2"])
        >>> df.select(bitxor("bit1", "bit2")).collect()
        [Row(BITXOR("BIT1", "BIT2")=0), Row(BITXOR("BIT1", "BIT2")=6), Row(BITXOR("BIT1", "BIT2")=6), Row(BITXOR("BIT1", "BIT2")=8)]

    Additional Example with padside parameter::
        >>> from snowflake.snowpark.functions import to_binary
        >>> df = session.create_dataframe([['1110', '1011']], schema=["a", "b"])
        >>> result = df.select(bitxor(to_binary("a"), to_binary("b"), padside="LEFT").alias("RESULT")).collect()
        >>> expected = b'\x01\x01'
        >>> actual = result[0]["RESULT"]
        >>> assert  isinstance(actual, bytearray)
        >>> assert actual == expected
    """
    c1 = _to_col_if_str(expr1, "bitxor")
    c2 = _to_col_if_str(expr2, "bitxor")

    if padside is not None:
        return builtin("bitxor", _emit_ast=_emit_ast)(c1, c2, padside)
    else:
        return builtin("bitxor", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def getbit(
    integer_expr: ColumnOrName,
    bit_position: Union[ColumnOrName, int],
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the bit value at the specified position in an integer expression.
    The bit position is 0-indexed from the right (least significant bit).

    Example::

        >>> df = session.create_dataframe([11], schema=["a"])
        >>> df.select(getbit("a", 3)).collect()
        [Row(GETBIT("A", 3)=1)]
    """
    c = _to_col_if_str(integer_expr, "getbit")
    pos = (
        _to_col_if_str_or_int(bit_position, "getbit")
        if bit_position is not None
        else None
    )
    return builtin("getbit", _emit_ast=_emit_ast)(c, pos)


@publicapi
def getdate(_emit_ast: bool = True) -> Column:
    """
    Returns the current timestamp for the system in the local time zone.

    Returns:
        A :class:`~snowflake.snowpark.Column` with the current date and time.

    Example::

        >>> df = session.create_dataframe([1], schema=["a"])
        >>> result = df.select(getdate()).collect()
        >>> import datetime
        >>> assert isinstance(result[0]["GETDATE()"], datetime.datetime)
    """
    return builtin("getdate", _emit_ast=_emit_ast)()


@publicapi
def localtime(_emit_ast: bool = True) -> Column:
    """
    Returns the current time for the system.

    Returns:
        A :class:`~snowflake.snowpark.Column` with the current local time.

    Example::

        >>> import datetime
        >>> result = session.create_dataframe([1]).select(localtime()).collect()
        >>> assert isinstance(result[0]["LOCALTIME()"], datetime.time)
    """
    return builtin("localtime", _emit_ast=_emit_ast)()


@publicapi
def systimestamp(_emit_ast: bool = True) -> Column:
    """
    Returns the current timestamp for the system.

    Returns:
        A :class:`~snowflake.snowpark.Column` with the current system timestamp.

    Example::

        >>> df = session.create_dataframe([1], schema=["a"])
        >>> result = df.select(systimestamp()).collect()
        >>> import datetime
        >>> assert isinstance(result[0]["SYSTIMESTAMP()"], datetime.datetime)
    """
    return builtin("systimestamp", _emit_ast=_emit_ast)()


@publicapi
def invoker_role(_emit_ast: bool = True) -> Column:
    """
    Returns the name of the role that was active when the current stored procedure or user-defined function was called.

    Returns:
        Column: A Snowflake `Column` object representing the name of the active role.

    Example::

        >>> df = session.create_dataframe([1])
        >>> result = df.select(invoker_role()).collect()
        >>> assert len(result) == 1
        >>> assert isinstance(result[0]["INVOKER_ROLE()"], str)
        >>> assert len(result[0]["INVOKER_ROLE()"]) > 0
    """
    return builtin("invoker_role", _emit_ast=_emit_ast)()


@publicapi
def invoker_share(_emit_ast: bool = True) -> Column:
    """
    Returns the name of the share that directly accessed the table or view where the INVOKER_SHARE
    function is invoked, otherwise the function returns None.

    Returns:
        Column: A Snowflake `Column` object representing the name of the active share.

    Example::
        >>> df = session.create_dataframe([1])
        >>> result = df.select(invoker_share().alias("INVOKER_SHARE")).collect()
        >>> assert result[0]["INVOKER_SHARE"] is None
    """
    return builtin("invoker_share", _emit_ast=_emit_ast)()


@publicapi
def is_application_role_in_session(role_name: str, _emit_ast: bool = True) -> Column:
    """
    Verifies whether the application role is activated in the consumer’s current session.

    Args:
        role_name (str): The name of the application role to check.

    Returns:
        A :class:`~snowflake.snowpark.Column` indicating whether the specified application role is active in the current session.

    Example::

        >>> df = session.create_dataframe([1])
        >>> result = df.select(is_application_role_in_session('ANALYST')).collect()
        >>> assert len(result) == 1
        >>> assert isinstance(result[0]["IS_APPLICATION_ROLE_IN_SESSION('ANALYST')"], bool)
    """
    return builtin("is_application_role_in_session", _emit_ast=_emit_ast)(role_name)


@publicapi
def is_database_role_in_session(
    role_name: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns True if the specified database role is granted to the current user and is currently in use; otherwise, returns False.

    Args:
        role_name (ColumnOrName): The name of the database role to check. Can be a string or a Column.

    Returns:
        Column: A Snowflake `Column` object representing the result of the check.

    Example::
        >>> from snowflake.snowpark.functions import lit
        >>> df = session.create_dataframe([1])
        >>> result = df.select(is_database_role_in_session(lit("PUBLIC")).alias("is_db_role_active")).collect()
        >>> assert len(result) == 1
        >>> assert isinstance(result[0]["IS_DB_ROLE_ACTIVE"], bool)
    """
    c = _to_col_if_str(role_name, "is_database_role_in_session")
    return builtin("is_database_role_in_session", _emit_ast=_emit_ast)(c)


@publicapi
def is_granted_to_invoker_role(role_name: str, _emit_ast: bool = True) -> Column:
    """
    Returns True if the role returned by the INVOKER_ROLE function inherits the privileges of the specified
    role in the argument based on the context in which the function is called.

    Args:
        role_name (str): The name of the role to check.

    Returns:
        Column: A Snowflake `Column` object representing the result of the check.

    Example::
        >>> from snowflake.snowpark.functions import lit
        >>> df = session.create_dataframe([1])
        >>> result = df.select(is_granted_to_invoker_role('ANALYST').alias('RESULT')).collect()
        >>> assert len(result) == 1
        >>> assert isinstance(result[0]["RESULT"], bool)
    """
    return builtin("is_granted_to_invoker_role", _emit_ast=_emit_ast)(role_name)


@publicapi
def is_role_in_session(role: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns True if the specified role is granted to the current user and is currently in use; otherwise, returns False.

    Args:
        role (ColumnOrName): A Column or column name containing the role name to check.

    Returns:
        Column: A Snowflake `Column` object representing the result of the check.

    Example::

        >>> df = session.create_dataframe([["ANALYST"], ["PUBLIC"], ["ACCOUNTADMIN"]], schema=["role_name"])
        >>> df.select(is_role_in_session(df["role_name"]).alias("is_role_active")).collect()
        [Row(IS_ROLE_ACTIVE=False), Row(IS_ROLE_ACTIVE=True), Row(IS_ROLE_ACTIVE=False)]
    """
    c = _to_col_if_str(role, "is_role_in_session")
    return builtin("is_role_in_session", _emit_ast=_emit_ast)(c)


@publicapi
def is_instance_role_in_session(
    instance_name: Union[str, Column],
    instance_role_name: Union[str, Column],
    _emit_ast: bool = True,
) -> Column:
    """
    Returns True if the active primary or secondary roles of the current session inherit the specified
    instance role; otherwise, returns False. It is an error, not False, if the instance does not exist or
    its class does not define the instance role.

    Args:
        instance_name: The (qualified) name of the instance of a class.
        instance_role_name: The name of the instance role. Each class defines its own instance roles, for
            example ``user`` for ``SNOWFLAKE.ML.ANOMALY_DETECTION``.

    Snowflake requires both arguments to be constants. A Python string is sent as a string literal (not as a
    column name); a :class:`~snowflake.snowpark.Column` must be a constant expression such as ``lit(...)``.

    Example::

        >>> df = session.create_dataframe([1])
        >>> result = df.select(is_instance_role_in_session("my_db.my_schema.my_anomaly_detector", "user")).collect()  # doctest: +SKIP
    """
    return builtin("is_instance_role_in_session", _emit_ast=_emit_ast)(
        instance_name, instance_role_name
    )


@publicapi
def is_organization_user_group_in_session(role: str, _emit_ast: bool = True) -> Column:
    """
    Returns True if the active primary or secondary roles of the current session inherit the specified role
    and the role is linked to an organization user group; otherwise, returns False.

    Args:
        role: The role name, matching the case in which Snowflake stores it. Snowflake requires a constant,
            so a Python string is sent as a string literal and columns are not supported.

    Example::

        >>> df = session.create_dataframe([1])
        >>> df.select(is_organization_user_group_in_session("PUBLIC").alias("r")).collect()
        [Row(R=False)]
    """
    return builtin("is_organization_user_group_in_session", _emit_ast=_emit_ast)(role)


@publicapi
def sys_context(
    namespace: Optional[Union[str, Column]],
    property_or_function: Union[str, Column],
    *args: Union[str, Column],
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the value of a property, or the result of a function, in a ``SNOWFLAKE$...`` context namespace
    (for example ``SNOWFLAKE$SESSION``, ``SNOWFLAKE$ENVIRONMENT`` or ``SNOWFLAKE$SESSION_ATTRIBUTES``).
    Without ``args`` the property is retrieved; with ``args`` the function is called with them, for example
    ``sys_context("SNOWFLAKE$SESSION", "IS_ROLE_ACTIVATED", "PUBLIC")``.
    It also reads the session attributes and session variables that :func:`set_sys_context` sets.

    The type of the result depends on the property or function. Most return a VARCHAR. Some, such as
    ``IS_ROLE_ACTIVATED`` and ``ID`` of ``SNOWFLAKE$SESSION``, return a BOOLEAN or NUMBER, or a VARCHAR in
    accounts that don't have the 2026_06 behavior change bundle. A cast, for example ``.cast("boolean")``,
    works in both cases, unless the result is NULL: Snowflake can then fail with "NULL result in a
    non-nullable column" if the result already has the type it is cast to.

    Args:
        namespace: The name of the context namespace. A Python string is sent as a string literal. ``None``
            (NULL) reads the session variable named by ``property_or_function``, without a namespace prefix.
        property_or_function: The name of the property, function, session attribute or session variable.
            A Python string is sent as a string literal.
        args: Arguments of the function. Python strings are sent as string literals.

    Snowflake requires all arguments to be constants, so a :class:`~snowflake.snowpark.Column` must be a
    constant expression such as ``lit(...)``; referencing a column is an error.

    Example::

        >>> df = session.create_dataframe([1])
        >>> df.select(sys_context("SNOWFLAKE$SESSION", "IS_ROLE_ACTIVATED", "PUBLIC").cast("boolean").alias("r")).collect()
        [Row(R=True)]
        >>> result = df.select(sys_context("SNOWFLAKE$ENVIRONMENT", "REGION")).collect()
        >>> assert result[0][0] is not None
    """
    return builtin("sys_context", _emit_ast=_emit_ast)(
        namespace, property_or_function, *args
    )


@publicapi
def set_sys_context(
    namespace: Optional[Union[str, Column]],
    key: Union[str, Column],
    value: Union[str, Column],
    _emit_ast: bool = True,
) -> Column:
    """
    Sets a context value. With the ``SNOWFLAKE$SESSION_ATTRIBUTES`` namespace the value is an immutable session
    attribute (setting an existing attribute fails) that can be read with :func:`sys_context`, and the result
    is always NULL. With any other namespace the value is stored as a session variable and the previous value
    (or NULL) is returned. Namespaces and keys are case-sensitive.

    Args:
        namespace: The namespace. A Python string is sent as a string literal. Except for
            ``SNOWFLAKE$SESSION_ATTRIBUTES``, it is the prefix of the session variable name: namespace
            ``"myns"`` and key ``"mykey"`` set the variable ``myns.mykey``. With ``None`` (NULL) there is no
            prefix, so ``key`` is the whole name of the session variable.
        key: The attribute or variable name. A Python string is sent as a string literal.
        value: The value, a Python string (sent as a string literal) or a constant string expression such as
            ``lit("v1")``.

    Snowflake requires all arguments to be constant strings. Referencing a column is an error, and so are
    numbers and casts, for example ``lit(5)`` or ``lit("v1").cast("string")``.

    Note:
        This function has a side effect, so set the value with a dedicated query, for example
        ``session.create_dataframe([1]).select(set_sys_context(...)).collect()``, or with
        ``session.sql("CALL SET_SYS_CONTEXT(...)").collect()``, and do not build further on that DataFrame:

        - Like any unused column, the call can be removed from the generated SQL, in which case nothing is
          set. For example, ``df.select(set_sys_context(...).alias("x"), "a").select("a")`` does not set it.
        - Snowflake sets the value when it compiles a statement that contains the call, even if no row
          evaluates it (for example with ``limit(0)``). Reading the schema of the DataFrame also compiles it.
          As a result, operations that read the schema before running the query, such as
          :meth:`DataFrame.cache_result`, fail for ``SNOWFLAKE$SESSION_ATTRIBUTES`` because the attribute
          is already set, and for other namespaces the returned "previous" value can be the new one.

    Example::

        >>> df = session.create_dataframe([1])
        >>> df.select(set_sys_context("snowpark_doctest", "k", "v1")).collect()  # doctest: +SKIP
        [Row(SET_SYS_CONTEXT('SNOWPARK_DOCTEST', 'K', 'V1')=None)]
        >>> df.select(sys_context("snowpark_doctest", "k").alias("r")).collect()  # doctest: +SKIP
        [Row(R='v1')]
    """
    return builtin("set_sys_context", _emit_ast=_emit_ast)(namespace, key, value)


@publicapi
def getvariable(name: str, _emit_ast: bool = True) -> Column:
    """
    Retrieves the value of a session variable by its name.

    Args:
        name (str): The name of the session variable to retrieve.

    Returns:
        Column: A Snowflake `Column` object representing the value of the specified session variable.

    Example::
        >>> result = session.create_dataframe([1]).select(getvariable("MY_VARIABLE").alias("RESULT")).collect()
        >>> assert result[0]["RESULT"] is None
    """
    return builtin("getvariable", _emit_ast=_emit_ast)(name)


@publicapi
def h3_cell_to_boundary(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """Returns the boundary of an H3 cell as a GeoJSON polygon.

    Args:
        cell_id (ColumnOrName): The H3 cell IDs.

    Returns:
        Column: The boundary of the H3 cell as a GeoJSON polygon string.

    Example::
        >>> df = session.create_dataframe([613036919424548863, 577023702256844799], schema=["cell_id"])
        >>> result = df.select(h3_cell_to_boundary(df["cell_id"]).alias("boundary")).collect()
        >>> len(result) == 2
        True
    """
    c = _to_col_if_str(cell_id, "h3_cell_to_boundary")
    return builtin("h3_cell_to_boundary", _emit_ast=_emit_ast)(c)


@publicapi
def h3_cell_to_parent(
    cell_id: ColumnOrName, target_resolution: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """Returns the parent H3 cell at the specified target resolution.

    Args:
        cell_id (ColumnOrName): The H3 cell IDs.
        target_resolution (ColumnOrName) : The target resolution levels.

    Returns:
        Column: The parent H3 cell at the target resolution.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[613036919424548863, 7], [608533319805566975, 6]], schema=["cell_id", "target_resolution"])
        >>> df.select(h3_cell_to_parent(col("cell_id"), col("target_resolution")).alias("parent_cell")).collect()
        [Row(PARENT_CELL=608533319805566975), Row(PARENT_CELL=604029720295636991)]
    """
    cell_id_c = _to_col_if_str(cell_id, "h3_cell_to_parent")
    target_resolution_c = _to_col_if_str(target_resolution, "h3_cell_to_parent")
    return builtin("h3_cell_to_parent", _emit_ast=_emit_ast)(
        cell_id_c, target_resolution_c
    )


@publicapi
def h3_cell_to_point(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the center point of an H3 cell as a GeoJSON Point object.

    Args:
        cell_id (ColumnOrName): The H3 cell IDs.

    Returns:
        Column: GeoJSON Point objects representing the center points of the H3 cells.

    Example::
        >>> import json
        >>> df = session.create_dataframe([613036919424548863], schema=["cell_id"])
        >>> result = df.select(h3_cell_to_point(df["cell_id"]).alias("POINT")).collect()
        >>> assert len(result) == 1
        >>> point_json = json.loads(result[0]["POINT"])
        >>> assert point_json["type"] == "Point"
        >>> assert "coordinates" in point_json
        >>> assert len(point_json["coordinates"]) == 2
    """
    c = _to_col_if_str(cell_id, "h3_cell_to_point")
    return builtin("h3_cell_to_point", _emit_ast=_emit_ast)(c)


@publicapi
def h3_compact_cells(array_of_cell_ids: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns a compacted array of H3 cell IDs by merging cells at the same resolution into their parent cells when possible.

    Args:
        array_of_cell_ids (ColumnOrName): An array of H3 cell IDs to be compacted.

    Returns:
        Column: An array of compacted H3 cell IDs.

    Example::
        >>> df = session.create_dataframe([
        ...     [[622236750562230271, 622236750562263039, 622236750562295807, 622236750562328575, 622236750562361343, 622236750562394111, 622236750562426879, 622236750558396415]]
        ... ], schema=["cell_ids"])
        >>> df.select(h3_compact_cells(df["cell_ids"]).alias("compacted")).collect()
        [Row(COMPACTED='[\\n  622236750558396415,\\n  617733150935089151\\n]')]
    """
    c = _to_col_if_str(array_of_cell_ids, "h3_compact_cells")
    return builtin("h3_compact_cells", _emit_ast=_emit_ast)(c)


@publicapi
def h3_compact_cells_strings(
    array_of_cell_ids: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns a compacted array of H3 cell IDs by removing redundant cells that are covered by their parent cells at coarser resolutions.

    Args:
        array_of_cell_ids (ColumnOrName): An array of H3 cell ID strings to be compacted.

    Returns:
        Column: The compacted array of H3 cell ID strings.

    Example::

        >>> df = session.create_dataframe([[
        ...     ['8a2a10705507fff', '8a2a1070550ffff', '8a2a10705517fff', '8a2a1070551ffff',
        ...      '8a2a10705527fff', '8a2a1070552ffff', '8a2a10705537fff', '8a2a10705cdffff']
        ... ]], schema=["cell_ids"])
        >>> df.select(h3_compact_cells_strings("cell_ids").alias("compacted")).collect()
        [Row(COMPACTED='[\\n  "8a2a10705cdffff",\\n  "892a1070553ffff"\\n]')]
    """
    c = _to_col_if_str(array_of_cell_ids, "h3_compact_cells_strings")
    return builtin("h3_compact_cells_strings", _emit_ast=_emit_ast)(c)


@publicapi
def h3_coverage(
    geography_expression: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs that cover the given geography at the specified resolution.

    Args:
        geography_expression (ColumnOrName) : A GEOGRAPHY object.
        target_resolution (ColumnOrName) : The target H3 resolution (0-15).

    Returns:
        Column: An array of H3 cell IDs as strings.

    Example::
        >>> from snowflake.snowpark.functions import to_geography, lit
        >>> df = session.create_dataframe([
        ...     ["POLYGON((-122.481889 37.826683,-122.479487 37.808548,-122.474150 37.808904,-122.476510 37.826935,-122.481889 37.826683))"]
        ... ], schema=["polygon_wkt"])
        >>> result = df.select(h3_coverage(to_geography(df["polygon_wkt"]), lit(8)).alias("h3_cells")).collect()
        >>> result
        [Row(H3_CELLS='[\\n  613196571539931135,\\n  613196571542028287,\\n  613196571548319743,\\n  613196571550416895,\\n  613196571560902655,\\n  613196571598651391\\n]')]
    """
    geography_col = _to_col_if_str(geography_expression, "h3_coverage")
    resolution_col = _to_col_if_str(target_resolution, "h3_coverage")
    return builtin("h3_coverage", _emit_ast=_emit_ast)(geography_col, resolution_col)


@publicapi
def h3_coverage_strings(
    geography_expression: ColumnOrName,
    target_resolution: Union[ColumnOrName, int],
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell identifiers as strings that cover the given geography at the specified resolution.

    Args:
        geography_expression (ColumnOrName): The GEOGRAPHY to cover.
        target_resolution (ColumnOrName, int): The H3 resolution level (0-15).

    Returns:
        Column: An array of H3 cell identifiers as strings.

    Example::

        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     "POLYGON((-122.481889 37.826683,-122.479487 37.808548,-122.474150 37.808904,-122.476510 37.826935,-122.481889 37.826683))"
        ... ], schema=["geo_wkt"])
        >>> df.select(h3_coverage_strings(to_geography(df["geo_wkt"]), 8).alias("h3_cells")).collect()
        [Row(H3_CELLS='[\\n  "8828308701fffff",\\n  "8828308703fffff",\\n  "8828308709fffff",\\n  "882830870bfffff",\\n  "8828308715fffff",\\n  "8828308739fffff"\\n]')]
    """
    geo_col = _to_col_if_str(geography_expression, "h3_coverage_strings")
    res_col = (
        target_resolution
        if isinstance(target_resolution, Column)
        else lit(target_resolution)
    )
    return builtin("h3_coverage_strings", _emit_ast=_emit_ast)(geo_col, res_col)


@publicapi
def h3_get_resolution(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
        Returns the resolution of an H3 cell ID.

    Args:
        cell_id (ColumnOrName): The H3 cell ID.

    Returns:
        Column: The resolution of the H3 cell ID.

    Example::

        >>> df = session.create_dataframe([617540519050084351, 617540519050084352], schema=["cell_id"])
        >>> df.select(h3_get_resolution(df["cell_id"]).alias("resolution")).collect()
        [Row(RESOLUTION=9), Row(RESOLUTION=9)]
    """
    c = _to_col_if_str(cell_id, "h3_get_resolution")
    return builtin("h3_get_resolution", _emit_ast=_emit_ast)(c)


@publicapi
def h3_grid_disk(
    cell_id: ColumnOrName, k_value: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns an array of H3 cell IDs within k distance of the origin cell.

    Args:
        cell_id (ColumnOrName): The H3 cell ID as the center of the disk.
        k_value (ColumnOrName): The distance (number of rings) from the center cell.

    Returns:
        Column: An array of H3 cell IDs within the specified distance.

    Example::

        >>> df = session.create_dataframe([[617540519050084351, 1], [617540519050084351, 2]], schema=["cell_id", "k_value"])
        >>> df.select(h3_grid_disk("cell_id", "k_value").alias("grid_disk")).collect()
        [Row(GRID_DISK='[\\n  617540519050084351,\\n  617540519051657215,\\n  617540519050608639,\\n  617540519050870783,\\n  617540519050346495,\\n  617540519051395071,\\n  617540519051132927\\n]'), Row(GRID_DISK='[\\n  617540519050084351,\\n  617540519051657215,\\n  617540519050608639,\\n  617540519050870783,\\n  617540519050346495,\\n  617540519051395071,\\n  617540519051132927,\\n  617540519048249343,\\n  617540519048773631,\\n  617540519089143807,\\n  617540519088095231,\\n  617540519107756031,\\n  617540519108018175,\\n  617540519104086015,\\n  617540519103561727,\\n  617540519046414335,\\n  617540519047462911,\\n  617540519044579327,\\n  617540519044317183\\n]')]
    """
    cell_id_col = _to_col_if_str(cell_id, "h3_grid_disk")
    k_value_col = _to_col_if_str(k_value, "h3_grid_disk")
    return builtin("h3_grid_disk", _emit_ast=_emit_ast)(cell_id_col, k_value_col)


@publicapi
def h3_grid_distance(
    cell_id_1: ColumnOrName, cell_id_2: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
        Returns the grid distance between two H3 cell IDs.

    Args:
        cell_id_1 (ColumnOrName): The first H3 cell ID column or value.
        cell_id_2 (ColumnOrName): The second H3 cell ID column or value.

    Returns:
        Column: The grid distance between the two H3 cells.

    Example::
        >>> df = session.create_dataframe([[617540519103561727, 617540519052967935]], schema=["cell_id_1", "cell_id_2"])
        >>> df.select(h3_grid_distance(df["cell_id_1"], df["cell_id_2"]).alias("distance")).collect()
        [Row(DISTANCE=5)]
    """
    cell_id_1 = _to_col_if_str(cell_id_1, "h3_grid_distance")
    cell_id_2 = _to_col_if_str(cell_id_2, "h3_grid_distance")
    return builtin("h3_grid_distance", _emit_ast=_emit_ast)(cell_id_1, cell_id_2)


@publicapi
def array_remove_at(
    array: ColumnOrName, position: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns an ARRAY with the element at the specified position removed.

    Args:
        array (ColumnOrName): Column containing the source ARRAY.
        position (ColumnOrName): Column containing a (zero-based) position in the source ARRAY.
            The element at this position is removed from the resulting ARRAY.
            A negative position is interpreted as an index from the back of the array (e.g. -1 removes the last element in the array).

    Returns:
        Column: The resulting ARRAY with the specified element removed.

    Example::

        >>> df = session.create_dataframe([([2, 5, 7], 0), ([2, 5, 7], -1), ([2, 5, 7], 10)], schema=["array_col", "position_col"])
        >>> df.select(array_remove_at("array_col", "position_col").alias("result")).collect()
        [Row(RESULT='[\\n  5,\\n  7\\n]'), Row(RESULT='[\\n  2,\\n  5\\n]'), Row(RESULT='[\\n  2,\\n  5,\\n  7\\n]')]
    """
    a = _to_col_if_str(array, "array_remove_at")
    p = _to_col_if_str(position, "array_remove_at")
    return builtin("array_remove_at", _emit_ast=_emit_ast)(a, p)


@publicapi
def as_boolean(variant: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Casts a VARIANT value to a boolean.

    Args:
        variant (ColumnOrName): A Column or column name containing VARIANT values to be cast to boolean.

    Returns:
        ColumnL The boolean values cast from the VARIANT input.

    Example::
        >>> from snowflake.snowpark.functions import to_variant, to_boolean
        >>> df = session.create_dataframe([
        ...     [True],
        ...     [False]
        ... ], schema=["a"])
        >>> df.select(as_boolean(to_variant(to_boolean(df["a"]))).alias("result")).collect()
        [Row(RESULT=True), Row(RESULT=False)]
    """
    c = _to_col_if_str(variant, "as_boolean")
    return builtin("as_boolean", _emit_ast=_emit_ast)(c)


@publicapi
def boolor_agg(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the logical OR of all non-NULL records in a group. If all records are NULL, returns NULL.

    Args:
        expr (ColumnOrName): Boolean values to aggregate.

    Returns:
        Column: The logical OR aggregation result.

    Example::

        >>> df = session.create_dataframe([
        ...     [True, False, True],
        ...     [False, False, False],
        ...     [True, True, False],
        ...     [False, True, True]
        ... ], schema=["a", "b", "c"])
        >>> df.select(
        ...     boolor_agg(df["a"]).alias("boolor_a"),
        ...     boolor_agg(df["b"]).alias("boolor_b"),
        ...     boolor_agg(df["c"]).alias("boolor_c")
        ... ).collect()
        [Row(BOOLOR_A=True, BOOLOR_B=True, BOOLOR_C=True)]
    """
    c = _to_col_if_str(expr, "boolor_agg")
    return builtin("boolor_agg", _emit_ast=_emit_ast)(c)


@publicapi
def chr(col: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Converts a Unicode code point (including 7-bit ASCII) into the character that matches the input Unicode.

    Args:
        col (ColumnOrName): Integer Unicode code points.

    Returns:
        Column: The corresponding character for each code point.

    Example::

        >>> df = session.create_dataframe([83, 33, 169, 8364, None], schema=['a'])
        >>> df.select(df.a, chr(df.a).as_('char')).sort(df.a).show()
        -----------------
        |"A"   |"CHAR"  |
        -----------------
        |NULL  |NULL    |
        |33    |!       |
        |83    |S       |
        |169   |©       |
        |8364  |€       |
        -----------------
        <BLANKLINE>
    """
    c = _to_col_if_str(col, "chr")
    return builtin("chr", _emit_ast=_emit_ast)(c)


@publicapi
def div0null(
    dividend: Union[ColumnOrName, int, float],
    divisor: Union[ColumnOrName, int, float],
    _emit_ast: bool = True,
) -> Column:
    """
    Performs division like the division operator (/), but returns 0 when the divisor is 0 or NULL (rather than reporting an error).

    Args:
        dividend (ColumnOrName, int, float): The dividend.
        divisor (ColumnOrName, int, float): The divisor.

    Returns:
        Column: The result of the division, with 0 returned for cases where the divisor is 0 or NULL.

    Example::

        >>> df = session.create_dataframe([[10, 2], [10, 0], [10, None]], schema=["dividend", "divisor"])
        >>> df.select(div0null(df["dividend"], df["divisor"]).alias("result")).collect()
        [Row(RESULT=Decimal('5.000000')), Row(RESULT=Decimal('0.000000')), Row(RESULT=Decimal('0.000000'))]
    """
    dividend_col = (
        lit(dividend)
        if isinstance(dividend, (int, float))
        else _to_col_if_str(dividend, "div0null")
    )
    divisor_col = (
        lit(divisor)
        if isinstance(divisor, (int, float))
        else _to_col_if_str(divisor, "div0null")
    )
    return builtin("div0null", _emit_ast=_emit_ast)(dividend_col, divisor_col)


@publicapi
def dp_interval_high(aggregated_column: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the high end of the confidence interval for a differentially private aggregate.
    This function is used with differential privacy aggregation functions to provide
    the upper bound of the confidence interval for the aggregated result.

    Args:
        aggregated_column (ColumnOrName): The result of a differential privacy aggregation function.

    Returns:
        Column: The high end of the confidence interval for the differentially private aggregate.

    Example::

        >>> from snowflake.snowpark.functions import sum as sum_
        >>> df = session.create_dataframe([[10], [20], [30]], schema=["num_claims"])
        >>> df.select(sum_(df["num_claims"]).alias("sum_claims")).select(dp_interval_high("sum_claims")).collect()
        [Row(DP_INTERVAL_HIGH("SUM_CLAIMS")=None)]
    """
    c = _to_col_if_str(aggregated_column, "dp_interval_high")
    return builtin("dp_interval_high", _emit_ast=_emit_ast)(c)


@publicapi
def dp_interval_low(aggregated_column: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the lower bound of the confidence interval for a differentially private aggregate. This function is used with differential privacy aggregation functions to provide statistical bounds on the results.

    Args:
        aggregated_column (ColumnOrName): The differentially private aggregate result.

    Returns:
        Column: The lower bound of the confidence interval.

    Example::

        >>> from snowflake.snowpark.functions import sum as sum_
        >>> df = session.create_dataframe([[10], [20], [30]], schema=["num_claims"])
        >>> result = df.select(sum_("num_claims").alias("sum_claims")).select(dp_interval_low("sum_claims").alias("interval_low"))
        >>> result.collect()
        [Row(INTERVAL_LOW=None)]
    """
    c = _to_col_if_str(aggregated_column, "dp_interval_low")
    return builtin("dp_interval_low", _emit_ast=_emit_ast)(c)


@publicapi
def hex_decode_binary(input_expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Decodes a hex-encoded string to binary data.

    Args:
        input_expr (:class:`ColumnOrName`): the hex-encoded string to decode.
    Returns:
        :class:`Column`: the decoded binary data.

    Example::

        >>> df = session.create_dataframe(['48454C4C4F', '576F726C64'], schema=['hex_string'])
        >>> df.select(hex_decode_binary(df['hex_string']).alias('decoded_binary')).collect()
        [Row(DECODED_BINARY=bytearray(b'HELLO')), Row(DECODED_BINARY=bytearray(b'World'))]
    """
    c = _to_col_if_str(input_expr, "hex_decode_binary")
    return builtin("hex_decode_binary", _emit_ast=_emit_ast)(c)


@publicapi
def last_query_id(num: ColumnOrName = None, _emit_ast: bool = True) -> Column:
    """
    Returns the query ID of the last statement executed in the current session.
    If num is specified, returns the query ID of the nth statement executed in the current session.

    Args:
        num (ColumnOrName, optional): The number of statements back to retrieve the query ID for. If None, returns the query ID of the last statement.

    Returns:
        Column: The query ID as a string.

    Example::

        >>> df = session.create_dataframe([1], schema=["a"])
        >>> result1 = df.select(last_query_id().alias("QUERY_ID")).collect()
        >>> assert len(result1) == 1
        >>> assert isinstance(result1[0]["QUERY_ID"], str)
        >>> assert len(result1[0]["QUERY_ID"]) > 0
        >>> result2 = df.select(last_query_id(1).alias("QUERY_ID")).collect()
        >>> assert len(result2) == 1
        >>> assert isinstance(result2[0]["QUERY_ID"], str)
        >>> assert len(result2[0]["QUERY_ID"]) > 0
    """
    if num is None:
        return builtin("last_query_id", _emit_ast=_emit_ast)()
    else:
        return builtin("last_query_id", _emit_ast=_emit_ast)(num)


@publicapi
def last_transaction(_emit_ast: bool = True) -> Column:
    """
    Returns the query ID of the last transaction committed or rolled back in the current session. If no transaction has been committed or rolled back in the current session, returns NULL.

    Returns:
        Column: The last transaction.

    Example::

        >>> df = session.create_dataframe([1])
        >>> result = df.select(last_transaction()).collect()
        >>> # Result will be None if no transaction has occurred
        >>> assert result[0]['LAST_TRANSACTION()'] is None or isinstance(result[0]['LAST_TRANSACTION()'], str)
    """
    return builtin("last_transaction", _emit_ast=_emit_ast)()


@publicapi
def booland(expr1: ColumnOrName, expr2: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Computes the Boolean AND of two numeric expressions. In accordance with Boolean semantics:
        - Non-zero values (including negative numbers) are regarded as True.
        - Zero values are regarded as False.

    Args:
        expr1 (ColumnOrName): The first boolean expression.
        expr2 (ColumnOrName): The second boolean expression.

    Returns:
        - True if both expressions are non-zero.
        - False if both expressions are zero or one expression is zero and the other expression is non-zero or NULL.
        - NULL if both expressions are NULL or one expression is NULL and the other expression is non-zero.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[1, -2], [0, 2], [0, 0], [5, 3]], schema=["a", "b"])
        >>> df.select(booland(col("a"), col("b")).alias("result")).collect()
        [Row(RESULT=True), Row(RESULT=False), Row(RESULT=False), Row(RESULT=True)]
    """
    c1 = _to_col_if_str(expr1, "booland")
    c2 = _to_col_if_str(expr2, "booland")
    return builtin("booland", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def boolnot(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Computes the Boolean NOT of a single numeric expression. In accordance with Boolean semantics:
        - Non-zero values (including negative numbers) are regarded as True.
        - Zero values are regarded as False.

    Args:
        expr (ColumnOrName): A numeric expression to be evaluated.

    Returns:
        - True if the expression is zero.
        - False if the expression is non-zero.
        - NULL if the expression is NULL.

    Example::

        >>> df = session.create_dataframe([0, 10, -5], schema=["a"])
        >>> df.select(boolnot("a")).collect()
        [Row(BOOLNOT("A")=True), Row(BOOLNOT("A")=False), Row(BOOLNOT("A")=False)]
    """
    c = _to_col_if_str(expr, "boolnot")
    return builtin("boolnot", _emit_ast=_emit_ast)(c)


@publicapi
def boolor(expr1: ColumnOrName, expr2: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Computes the Boolean OR of two numeric expressions. In accordance with Boolean semantics:
        - Non-zero values (including negative numbers) are regarded as True.
        - Zero values are regarded as False.

    Args:
        expr1 (ColumnOrName): The first boolean expression.
        expr2 (ColumnOrName): The second boolean expression.

    Returns:
        - True if both expressions are non-zero or the first expression is non-zero and the second expression is zero or None.
        - False if both expressions are zero.
        - None if both expressions are None or the first expression is None and the second expression is zero.

    Example::

        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([
        ...     [1, 2],
        ...     [-1, 0],
        ...     [3, None],
        ...     [0, 0],
        ...     [None, 0],
        ...     [None, None]
        ... ], schema=["expr1", "expr2"])
        >>> df.select(boolor(col("expr1"), col("expr2")).alias("result")).collect()
        [Row(RESULT=True), Row(RESULT=True), Row(RESULT=True), Row(RESULT=False), Row(RESULT=None), Row(RESULT=None)]
    """
    c1 = _to_col_if_str(expr1, "boolor")
    c2 = _to_col_if_str(expr2, "boolor")
    return builtin("boolor", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def boolxor(expr1: ColumnOrName, expr2: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Computes the Boolean XOR of two numeric expressions (i.e. one of the expressions, but not both expressions, is True). In accordance with Boolean semantics:
        - Non-zero values (including negative numbers) are regarded as True.
        - Zero values are regarded as False.

    Args:
        expr1 (ColumnOrName): First numeric expression or a string name of the column.
        expr2 (ColumnOrName): Second numeric expression or a string name of the column.

    Returns:
        - True if exactly one of the expressions is non-zero.
        - False if both expressions are zero or both expressions are non-zero.
        - None if both expressions are None, or one expression is None and the other expression is zero.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[2, 0], [1, -1], [0, 0], [None, 3]], schema=["a", "b"])
        >>> df.select(boolxor(col("a"), col("b")).alias("result")).collect()
        [Row(RESULT=True), Row(RESULT=False), Row(RESULT=False), Row(RESULT=None)]
    """
    c1 = _to_col_if_str(expr1, "boolxor")
    c2 = _to_col_if_str(expr2, "boolxor")
    return builtin("boolxor", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def decode(expr: ColumnOrName, *args: ColumnOrName, _emit_ast: bool = True) -> Column:
    """Decodes an expression by comparing it with search values and returning corresponding result values.

    Similar to a Case statement, this function compares an expression to one or more search values
    and returns the corresponding result when a match is found.

    Args:
        expr (ColumnOrName): The expression to decode.
        *args (ColumnOrName): Variable length argument list containing pairs of search values and
            result values, with an optional default value at the end.


    Returns:
        Column: The decoded result.

    Example:

        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([[1, 1], [2, 4], [16, 24]], schema=["a", "b"])
        >>> df.select(decode(col("a"), lit(1), lit("one"), lit(2), lit("two"), lit("default")).alias("RESULT")).collect()
        [Row(RESULT='one'), Row(RESULT='two'), Row(RESULT='default')]
    """
    expr_col = _to_col_if_str(expr, "decode")
    arg_cols = [_to_col_if_str(arg, "decode") for arg in args]
    return builtin("decode", _emit_ast=_emit_ast)(expr_col, *arg_cols)


@publicapi
def greatest_ignore_nulls(*columns: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the largest value from a list of expressions, ignoring None values.
    If all argument values are None, the result is None.

    Args:
        columns (ColumnOrName): The name strings to compare.

    Returns:
        Column: The greatest value, ignoring None values.

    Examples::

        >>> df = session.create_dataframe([[1, 2, 3, 4.25], [2, 4, -1, None], [3, 6, None, -2.75]], schema=["a", "b", "c", "d"])
        >>> df.select(greatest_ignore_nulls(df["a"], df["b"], df["c"], df["d"]).alias("greatest_ignore_nulls")).collect()
        [Row(GREATEST_IGNORE_NULLS=4.25), Row(GREATEST_IGNORE_NULLS=4.0), Row(GREATEST_IGNORE_NULLS=6.0)]
    """
    c = [_to_col_if_str(ex, "greatest_ignore_nulls") for ex in columns]
    return builtin("greatest_ignore_nulls", _emit_ast=_emit_ast)(*c)


@publicapi
def least_ignore_nulls(*columns: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the smallest value from a list of expressions, ignoring None values.
    If all argument values are None, the result is None.

    Args:
        columns (ColumnOrName): list of column or column names to compare.

    Returns:
        Column: The smallest value from the list of expressions, ignoring None values.

    Example::

        >>> df = session.create_dataframe([[1, 2, 3], [2, 4, -1], [3, 6, None]], schema=["a", "b", "c"])
        >>> df.select(least_ignore_nulls(df["a"], df["b"], df["c"]).alias("least_ignore_nulls")).collect()
        [Row(LEAST_IGNORE_NULLS=1), Row(LEAST_IGNORE_NULLS=-1), Row(LEAST_IGNORE_NULLS=3)]
    """
    c = [_to_col_if_str(ex, "least_ignore_nulls") for ex in columns]
    return builtin("least_ignore_nulls", _emit_ast=_emit_ast)(*c)


@publicapi
def nullif(expr1: ColumnOrName, expr2: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns None if expr1 is equal to expr2, otherwise returns expr1.

    Args:
        expr1 (ColumnOrName): The first expression to compare.
        expr2 (ColumnOrName): The second expression to compare.

    Returns:
        Column: None if expr1 is equal to expr2, otherwise expr1.

    Example::

        >>> df = session.create_dataframe([[0, 0], [0, 1], [1, 0], [1, 1], [None, 0]], schema=["a", "b"])
        >>> df.select(nullif(df["a"], df["b"]).alias("result")).collect()
        [Row(RESULT=None), Row(RESULT=0), Row(RESULT=1), Row(RESULT=None), Row(RESULT=None)]
    """
    c1 = _to_col_if_str(expr1, "nullif")
    c2 = _to_col_if_str(expr2, "nullif")
    return builtin("nullif", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def nvl2(
    expr1: ColumnOrName,
    expr2: ColumnOrName,
    expr3: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns expr2 if expr1 is not None, otherwise returns expr3.

    Args:
        expr1 (ColumnOrName): The expression to test for None.
        expr2 (ColumnOrName): The value to return if expr1 is not None.
        expr3 (ColumnOrName): The value to return if expr1 is None.

    Returns:
        Column: The result of the nvl2 function.

    Example::

        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([
        ...     [0, 5, 3],
        ...     [0, 5, None],
        ...     [0, None, 3],
        ...     [None, 5, 3],
        ...     [None, None, 3]
        ... ], schema=["a", "b", "c"])
        >>> df.select(nvl2(col("a"), col("b"), col("c")).alias("nvl2_result")).collect()
        [Row(NVL2_RESULT=5), Row(NVL2_RESULT=5), Row(NVL2_RESULT=None), Row(NVL2_RESULT=3), Row(NVL2_RESULT=3)]
    """
    c1 = _to_col_if_str(expr1, "nvl2")
    c2 = _to_col_if_str(expr2, "nvl2")
    c3 = _to_col_if_str(expr3, "nvl2")
    return builtin("nvl2", _emit_ast=_emit_ast)(c1, c2, c3)


@publicapi
def regr_valx(y: ColumnOrName, x: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns None if either argument is None; otherwise, returns the second argument.
    Note that REGR_VALX is a None-preserving function, while the more commonly-used NVL is a None-replacing function.

    Args:
        y (ColumnOrName): The dependent variable column.
        x (ColumnOrName): The independent variable column.

    Returns:
        Column: The result of the regr_valx function.

    Example::

        >>> from snowflake.snowpark import Row
        >>> df = session.create_dataframe([[2.0, 1.0], [None, 3.0], [6.0, None]], schema=["col_y", "col_x"])
        >>> result = df.select(regr_valx(df["col_y"], df["col_x"]).alias("result")).collect()
        >>> assert result == [Row(RESULT=1.0), Row(RESULT=None), Row(RESULT=None)]

        Important: Note the order of the arguments; y precedes x
    """
    y_col = _to_col_if_str(y, "regr_valx")
    x_col = _to_col_if_str(x, "regr_valx")
    return builtin("regr_valx", _emit_ast=_emit_ast)(y_col, x_col)


@publicapi
def h3_polygon_to_cells(
    geography_polygon: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """Returns the H3 cell IDs contained by the input polygon at the specified resolution.

    Args:
        geography_polygon (ColumnOrName): A GEOGRAPHY object representing a polygon.
        target_resolution (ColumnOrName): The H3 resolution (0-15).

    Returns:
        Column: An array of H3 cell IDs as integers.

    Example::
        >>> from snowflake.snowpark.functions import to_geography, lit
        >>> df = session.create_dataframe([
        ...     ['POLYGON((-122.481889 37.826683,-122.479487 37.808548,-122.474150 37.808904,-122.476510 37.826935,-122.481889 37.826683))']
        ... ], schema=["polygon_wkt"])
        >>> df.select(h3_polygon_to_cells(to_geography(df["polygon_wkt"]), lit(9))).collect()
        [Row(H3_POLYGON_TO_CELLS(TO_GEOGRAPHY("POLYGON_WKT"), 9)='[\\n  617700171177525247,\\n  617700171225497599,\\n  617700171167563775,\\n  617700171167825919,\\n  617700171188011007,\\n  617700171168350207,\\n  617700171168612351,\\n  617700171176476671,\\n  617700171168874495\\n]')]
    """
    geography_polygon_c = _to_col_if_str(geography_polygon, "h3_polygon_to_cells")
    target_resolution_c = _to_col_if_str(target_resolution, "h3_polygon_to_cells")
    return builtin("h3_polygon_to_cells", _emit_ast=_emit_ast)(
        geography_polygon_c, target_resolution_c
    )


@publicapi
def h3_polygon_to_cells_strings(
    geography_polygon: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs (as strings) that cover the given geography polygon at the specified resolution.

    Args:
        geography_polygon (ColumnOrName): The GEOGRAPHY polygon to convert to H3 cells.
        target_resolution (ColumnOrName): The H3 resolution level (0-15) for the output cells.

    Returns:
        Column: An array of H3 cell IDs as strings.

    Example::
        >>> from snowflake.snowpark.functions import to_geography, lit
        >>> df = session.create_dataframe([
        ...     ['POLYGON((-122.481889 37.826683,-122.479487 37.808548,-122.474150 37.808904,-122.476510 37.826935,-122.481889 37.826683))']
        ... ], schema=['polygon_wkt'])
        >>> df.select(h3_polygon_to_cells_strings(to_geography(df['polygon_wkt']), lit(9))).collect()
        [Row(H3_POLYGON_TO_CELLS_STRINGS(TO_GEOGRAPHY("POLYGON_WKT"), 9)='[\\n  "892830870bbffff",\\n  "89283087397ffff",\\n  "89283087023ffff",\\n  "89283087027ffff",\\n  "8928308715bffff",\\n  "8928308702fffff",\\n  "89283087033ffff",\\n  "892830870abffff",\\n  "89283087037ffff"\\n]')]
    """
    geography_polygon_c = _to_col_if_str(
        geography_polygon, "h3_polygon_to_cells_strings"
    )
    target_resolution_c = _to_col_if_str(
        target_resolution, "h3_polygon_to_cells_strings"
    )
    return builtin("h3_polygon_to_cells_strings", _emit_ast=_emit_ast)(
        geography_polygon_c, target_resolution_c
    )


@publicapi
def h3_string_to_int(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Converts an H3 cell ID from hexadecimal string representation to its integer representation.

    Args:
        cell_id (ColumnOrName): The H3 cell ID as a hexadecimal string.

    Returns:
        Column: The H3 cell ID as an integer.

    Example::

        >>> df = session.create_dataframe([['89283087033FFFF']], schema=["cell_id"])
        >>> df.select(h3_string_to_int(df["cell_id"]).alias("result")).collect()
        [Row(RESULT=617700171168612351)]
    """
    c = _to_col_if_str(cell_id, "h3_string_to_int")
    return builtin("h3_string_to_int", _emit_ast=_emit_ast)(c)


@publicapi
def h3_try_polygon_to_cells_strings(
    geography_polygon: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs as strings that cover the given geography polygon
    at the specified resolution. Returns NULL if the input is invalid.

    Args:
        geography_polygon (ColumnOrName): The GEOGRAPHY polygon.
        target_resolution (ColumnOrName): The target H3 resolution (0-15).

    Returns:
        Column: An array of H3 cell IDs as strings, or NULL if the input is invalid.

    Example::
        >>> from snowflake.snowpark.functions import to_geography, lit

        >>> df = session.create_dataframe([
        ...     ['POLYGON((-122.4194 37.7749, -122.4094 37.7749, -122.4094 37.7849, -122.4194 37.7849, -122.4194 37.7749))']
        ... ], schema=["polygon_wkt"])

        >>> df.select(h3_try_polygon_to_cells_strings(to_geography(df["polygon_wkt"]), lit(9))).collect()
        [Row(H3_TRY_POLYGON_TO_CELLS_STRINGS(TO_GEOGRAPHY("POLYGON_WKT"), 9)='[\\n  "8928308287bffff",\\n  "8928308280fffff",\\n  "89283082873ffff",\\n  "8928308286bffff",\\n  "89283082847ffff",\\n  "89283082863ffff",\\n  "89283082877ffff",\\n  "8928308280bffff",\\n  "89283082867ffff"\\n]')]
    """
    geography_col = _to_col_if_str(geography_polygon, "h3_try_polygon_to_cells_strings")
    resolution_col = _to_col_if_str(
        target_resolution, "h3_try_polygon_to_cells_strings"
    )
    return builtin("h3_try_polygon_to_cells_strings", _emit_ast=_emit_ast)(
        geography_col, resolution_col
    )


@publicapi
def h3_cell_to_children(
    cell_id: ColumnOrName, target_resolution: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the children of an H3 cell at a specified target resolution.

    Args:
        cell_id (ColumnOrName): The H3 cell ID to get children for.
        target_resolution (ColumnOrName): The target resolution for the children cells.

    Returns:
        Column: A JSON array string containing the children H3 cell IDs.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[613036919424548863, 9]], schema=["cell_id", "target_resolution"])
        >>> df.select(h3_cell_to_children(col("cell_id"), col("target_resolution")).alias("children")).collect()
        [Row(CHILDREN='[\\n  617540519050084351,\\n  617540519050346495,\\n  617540519050608639,\\n  617540519050870783,\\n  617540519051132927,\\n  617540519051395071,\\n  617540519051657215\\n]')]
    """
    cell_id_c = _to_col_if_str(cell_id, "h3_cell_to_children")
    target_resolution_c = _to_col_if_str(target_resolution, "h3_cell_to_children")
    return builtin("h3_cell_to_children", _emit_ast=_emit_ast)(
        cell_id_c, target_resolution_c
    )


@publicapi
def h3_cell_to_children_string(
    cell_id: ColumnOrName, target_resolution: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the children of the given H3 cell at the specified target resolution as a JSON array string.

    Args:
        cell_id (ColumnOrName): Column containing the H3 cell ID.
        target_resolution (ColumnOrName): Column containing the target resolution for the children cells.

    Returns:
        Column: A JSON array string containing the children H3 cell IDs.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["881F1D4887FFFFF", 9]], schema=["cell_id", "target_resolution"])
        >>> df.select(h3_cell_to_children_string(col("cell_id"), col("target_resolution"))).collect()
        [Row(H3_CELL_TO_CHILDREN_STRING("CELL_ID", "TARGET_RESOLUTION")='[\\n  "891f1d48863ffff",\\n  "891f1d48867ffff",\\n  "891f1d4886bffff",\\n  "891f1d4886fffff",\\n  "891f1d48873ffff",\\n  "891f1d48877ffff",\\n  "891f1d4887bffff"\\n]')]
    """
    cell_id_col = _to_col_if_str(cell_id, "h3_cell_to_children_string")
    target_resolution_col = _to_col_if_str(
        target_resolution, "h3_cell_to_children_string"
    )
    return builtin("h3_cell_to_children_string", _emit_ast=_emit_ast)(
        cell_id_col, target_resolution_col
    )


@publicapi
def h3_int_to_string(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Converts an H3 cell ID from integer format to string format.

    Args:
        cell_id (ColumnOrName): The H3 cell ID as an integer.

    Returns:
        Column: The H3 cell ID as a hexadecimal string.

    Example::
        >>> df = session.create_dataframe([617700171168612351], schema=["cell_id"])
        >>> df.select(h3_int_to_string(df["cell_id"]).alias("result")).collect()
        [Row(RESULT='89283087033ffff')]
    """
    c = _to_col_if_str(cell_id, "h3_int_to_string")
    return builtin("h3_int_to_string", _emit_ast=_emit_ast)(c)


@publicapi
def h3_try_grid_path(
    cell_id_1: ColumnOrName, cell_id_2: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the grid path between two H3 cell IDs. Returns None if no path exists
    or if the input cell IDs are invalid.

    Args:
        cell_id_1 (ColumnOrName): The first H3 cell ID.
        cell_id_2 (ColumnOrName): The second H3 cell ID.

    Returns:
        Column: An array of H3 cell IDs representing the grid path, or None if no path exists or if inputs are invalid.

    Example::

        >>> df = session.create_dataframe([['813d7ffffffffff', '81343ffffffffff']], schema=["cell1", "cell2"])
        >>> df.select(h3_try_grid_path(df["cell1"], df["cell2"]).alias("grid_path")).collect()
        [Row(GRID_PATH=None)]
    """
    c1 = _to_col_if_str(cell_id_1, "h3_try_grid_path")
    c2 = _to_col_if_str(cell_id_2, "h3_try_grid_path")
    return builtin("h3_try_grid_path", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def h3_try_polygon_to_cells(
    geography_polygon: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs that cover the given geography polygon at the specified resolution.
    This is a "try" version that returns None instead of raising an error if the conversion fails.

    Args:
        geography_polygon (ColumnOrName): The GEOGRAPHY polygon object.
        target_resolution (ColumnOrName): The H3 resolution level (0-15).

    Returns:
        Column: An array of H3 cell IDs as BIGINT values, or None if conversion fails.

    Example::

        >>> from snowflake.snowpark.functions import to_geography, lit
        >>> df = session.create_dataframe([
        ...     ['POLYGON((-122.4 37.8, -122.4 37.7, -122.3 37.7, -122.3 37.8, -122.4 37.8))']
        ... ], schema=['polygon_wkt'])
        >>> df.select(
        ...     h3_try_polygon_to_cells(to_geography(df['polygon_wkt']), lit(5))
        ... ).collect()
        [Row(H3_TRY_POLYGON_TO_CELLS(TO_GEOGRAPHY("POLYGON_WKT"), 5)='[\\n  599685771850416127\\n]')]
    """
    geography_polygon_c = _to_col_if_str(geography_polygon, "h3_try_polygon_to_cells")
    target_resolution_c = _to_col_if_str(target_resolution, "h3_try_polygon_to_cells")
    return builtin("h3_try_polygon_to_cells", _emit_ast=_emit_ast)(
        geography_polygon_c, target_resolution_c
    )


@publicapi
def h3_uncompact_cells(
    array_of_cell_ids: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs at the specified target resolution that are contained within the input array of H3 cell IDs.
    This function performs the opposite operation of H3_COMPACT_CELLS by expanding compacted cells to their constituent cells at a finer resolution.

    Args:
        array_of_cell_ids (ColumnOrName): Column containing an array of H3 cell IDs to uncompact
        target_resolution (ColumnOrName): Column containing the target H3 resolution level for the uncompacted cells

    Returns:
        Column: An array of H3 cell IDs at the target resolution

    Examples::
        >>> from snowflake.snowpark.functions import lit
        >>> df = session.create_dataframe([[[622236750558396415, 617733150935089151]]], schema=["cell_ids"])
        >>> df.select(h3_uncompact_cells(df["cell_ids"], lit(10)).alias("uncompacted")).collect()
        [Row(UNCOMPACTED='[\\n  622236750558396415,\\n  622236750562230271,\\n  622236750562263039,\\n  622236750562295807,\\n  622236750562328575,\\n  622236750562361343,\\n  622236750562394111,\\n  622236750562426879\\n]')]
    """
    array_col = _to_col_if_str(array_of_cell_ids, "h3_uncompact_cells")
    resolution_col = _to_col_if_str(target_resolution, "h3_uncompact_cells")
    return builtin("h3_uncompact_cells", _emit_ast=_emit_ast)(array_col, resolution_col)


@publicapi
def h3_uncompact_cells_strings(
    array_of_cell_ids: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs at the specified target resolution that are contained within
    the input array of H3 cell IDs. This function uncompacts H3 cells to a finer resolution.

    Args:
        array_of_cell_ids (ColumnOrName): An array of H3 cell ID strings.
        target_resolution (ColumnOrName): The target H3 resolution (0-15).

    Returns:
        Column: An array of H3 cell ID strings at the target resolution.

    Example::

        >>> from snowflake.snowpark.functions import array_construct, lit
        >>> df = session.create_dataframe([
        ...     [['8a2a1072339ffff', '892a1072377ffff']],
        ...     [['8a2a1072339ffff']]
        ... ], schema=["cell_ids"])
        >>> df.select(h3_uncompact_cells_strings(df["cell_ids"], lit(10)).alias("uncompacted")).collect()
        [Row(UNCOMPACTED='[\\n  "8a2a1072339ffff",\\n  "8a2a10723747fff",\\n  "8a2a1072374ffff",\\n  "8a2a10723757fff",\\n  "8a2a1072375ffff",\\n  "8a2a10723767fff",\\n  "8a2a1072376ffff",\\n  "8a2a10723777fff"\\n]'), Row(UNCOMPACTED='[\\n  "8a2a1072339ffff"\\n]')]
    """
    array_col = _to_col_if_str(array_of_cell_ids, "h3_uncompact_cells_strings")
    resolution_col = _to_col_if_str(target_resolution, "h3_uncompact_cells_strings")
    return builtin("h3_uncompact_cells_strings", _emit_ast=_emit_ast)(
        array_col, resolution_col
    )


@publicapi
def haversine(
    lat1: ColumnOrName,
    lon1: ColumnOrName,
    lat2: ColumnOrName,
    lon2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Calculates the great circle distance in kilometers between two points on Earth
    using the Haversine formula.

    Args:
        lat1 (ColumnOrName): The latitude of the first point in degrees.
        lon1 (ColumnOrName): The longitude of the first point in degrees.
        lat2 (ColumnOrName): The latitude of the second point in degrees.
        lon2 (ColumnOrName): The longitude of the second point in degrees.

    Returns:
        Column: The distance in kilometers between the two points.

    Example::

        >>> df = session.create_dataframe([[40.7127, -74.0059, 34.0500, -118.2500]], schema=["lat1", "lon1", "lat2", "lon2"])
        >>> df.select(haversine(df["lat1"], df["lon1"], df["lat2"], df["lon2"]).alias("distance")).collect()
        [Row(DISTANCE=3936.3850963892937)]
    """
    lat1_col = _to_col_if_str(lat1, "haversine")
    lon1_col = _to_col_if_str(lon1, "haversine")
    lat2_col = _to_col_if_str(lat2, "haversine")
    lon2_col = _to_col_if_str(lon2, "haversine")
    return builtin("haversine", _emit_ast=_emit_ast)(
        lat1_col, lon1_col, lat2_col, lon2_col
    )


@publicapi
def st_area(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the area of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object

    Returns:
        Column: The area of the input geography or geometry object

    Examples::
        >>> from snowflake.snowpark.functions import to_geometry
        >>> df = session.create_dataframe([
        ...     ['POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))'],
        ...     ['POINT(1 1)'],
        ...     ['LINESTRING(0 0, 1 1)']
        ... ], schema=["geom"])
        >>> df.select(st_area(to_geometry(df["geom"])).alias("area")).collect()
        [Row(AREA=1.0), Row(AREA=0.0), Row(AREA=0.0)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_area")
    return builtin("st_area", _emit_ast=_emit_ast)(c)


@publicapi
def st_asewkb(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the Extended Well-Known Binary (EWKB) representation of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): The GEOGRAPHY or GEOMETRY objects to convert to EWKB format

    Returns:
        Column: The EWKB representation as binary data

    Examples::
        >>> from snowflake.snowpark.functions import to_geography, col
        >>> from snowflake.snowpark import Row
        >>> df = session.create_dataframe([
        ...     ['POINT(-122.35 37.55)'],
        ...     ['LINESTRING(-124.20 42.00, -120.01 41.99)']
        ... ], schema=["g"])
        >>> df.select(st_asewkb(to_geography(col("g"))).alias("ewkb")).collect()
        [Row(EWKB=bytearray(b'\\x01\\x01\\x00\\x00 \\xe6\\x10\\x00\\x00fffff\\x96^\\xc0fffff\\xc6B@')), Row(EWKB=bytearray(b'\\x01\\x02\\x00\\x00 \\xe6\\x10\\x00\\x00\\x02\\x00\\x00\\x00\\xcd\\xcc\\xcc\\xcc\\xcc\\x0c_\\xc0\\x00\\x00\\x00\\x00\\x00\\x00E@q=\\n\\xd7\\xa3\\x00^\\xc0\\x1f\\x85\\xebQ\\xb8\\xfeD@'))]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_asewkb")
    return builtin("st_asewkb", _emit_ast=_emit_ast)(c)


@publicapi
def st_asewkt(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the Extended Well-Known Text (EWKT) representation of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY objects to convert to EWKT format

    Returns:
        Column: The EWKT representation as a string

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> from snowflake.snowpark import Row
        >>> df = session.create_dataframe([
        ...     ['POINT(-122.35 37.55)'],
        ...     ['LINESTRING(-124.20 42.00, -120.01 41.99)']
        ... ], schema=["g"])
        >>> result = df.select(st_asewkt(to_geography(df["g"])).alias("result")).collect()
        >>> assert result == [Row(RESULT='SRID=4326;POINT(-122.35 37.55)'), Row(RESULT='SRID=4326;LINESTRING(-124.2 42,-120.01 41.99)')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_asewkt")
    return builtin("st_asewkt", _emit_ast=_emit_ast)(c)


@publicapi
def st_asgeojson(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the GeoJSON representation of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): The GEOGRAPHY or GEOMETRY data.

    Returns:
        Column: The GeoJSON representation as a string.

    Example::

        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe(['POINT(-122.35 37.55)', 'LINESTRING(-124.20 42.00, -120.01 41.99)'], schema=['g'])
        >>> df = df.select(to_geography(col("g")).alias("geography"))
        >>> df.select(st_asgeojson(col("geography"))).collect()
        [Row(ST_ASGEOJSON("GEOGRAPHY")='{\\n  "coordinates": [\\n    -122.35,\\n    37.55\\n  ],\\n  "type": "Point"\\n}'), Row(ST_ASGEOJSON("GEOGRAPHY")='{\\n  "coordinates": [\\n    [\\n      -124.2,\\n      42\\n    ],\\n    [\\n      -120.01,\\n      41.99\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_asgeojson")
    return builtin("st_asgeojson", _emit_ast=_emit_ast)(c)


@publicapi
def st_aswkb(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the Well-Known Binary (WKB) representation of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): The GEOGRAPHY or GEOMETRY object.

    Returns:
        Column: The WKB representation as binary data.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     'POINT(-122.35 37.55)',
        ...     'LINESTRING(-124.20 42.00, -120.01 41.99)'
        ... ], schema=["g"])
        >>> df.select(st_aswkb(to_geography(col("g")))).collect()
        [Row(ST_ASWKB(TO_GEOGRAPHY("G"))=bytearray(b'\\x01\\x01\\x00\\x00\\x00fffff\\x96^\\xc0fffff\\xc6B@')), Row(ST_ASWKB(TO_GEOGRAPHY("G"))=bytearray(b'\\x01\\x02\\x00\\x00\\x00\\x02\\x00\\x00\\x00\\xcd\\xcc\\xcc\\xcc\\xcc\\x0c_\\xc0\\x00\\x00\\x00\\x00\\x00\\x00E@q=\\n\\xd7\\xa3\\x00^\\xc0\\x1f\\x85\\xebQ\\xb8\\xfeD@'))]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_aswkb")
    return builtin("st_aswkb", _emit_ast=_emit_ast)(c)


@publicapi
def h3_grid_path(
    cell_id_1: ColumnOrName, cell_id_2: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the grid path between two H3 cell IDs as a JSON array of H3 cell IDs.

    Args:
        cell_id_1 (ColumnOrName): The starting H3 cell ID.
        cell_id_2 (ColumnOrName): The ending H3 cell ID.

    Returns:
        Column: A JSON array of H3 cell IDs representing the grid path.

    Examples::

        >>> df = session.create_dataframe([
        ...     [617540519103561727, 617540519052967935],
        ...     [617540519046414335, 617540519047462911]
        ... ], schema=["cell_id_1", "cell_id_2"])
        >>> df.select(h3_grid_path("cell_id_1", "cell_id_2").alias("grid_path")).collect()
        [Row(GRID_PATH='[\\n  617540519103561727,\\n  617540519046414335,\\n  617540519047462911,\\n  617540519044055039,\\n  617540519045103615,\\n  617540519052967935\\n]'), Row(GRID_PATH='[\\n  617540519046414335,\\n  617540519047462911\\n]')]
    """
    c1 = _to_col_if_str(cell_id_1, "h3_grid_path")
    c2 = _to_col_if_str(cell_id_2, "h3_grid_path")
    return builtin("h3_grid_path", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def h3_is_pentagon(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns true if the given H3 cell ID is a pentagon.

    Args:
        cell_id (ColumnOrName): The H3 cell IDs.

    Returns:
        Column: Whether each H3 cell ID is a pentagon.

    Example::
        >>> df = session.create_dataframe([613036919424548863], schema=["cell_id"])
        >>> df.select(h3_is_pentagon(df["cell_id"]).alias("is_pentagon")).collect()
        [Row(IS_PENTAGON=False)]
        >>> df = session.create_dataframe(['804dfffffffffff'], schema=["cell_id"])
        >>> df.select(h3_is_pentagon(df["cell_id"]).alias("is_pentagon")).collect()
        [Row(IS_PENTAGON=True)]
    """
    c = _to_col_if_str(cell_id, "h3_is_pentagon")
    return builtin("h3_is_pentagon", _emit_ast=_emit_ast)(c)


@publicapi
def h3_is_valid_cell(cell_id: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Checks if the given H3 cell ID is valid.

    Args:
        cell_id (ColumnOrName): The H3 cell IDs to validate.

    Returns:
        Column: Whether each H3 cell ID is valid, returns True for valid H3 cell IDs, False for invalid ones, and None for None inputs.

    Example::

        >>> df = session.create_dataframe([613036919424548863, 123456789, None], schema=["cell_id"])
        >>> df.select(h3_is_valid_cell(df["cell_id"]).alias("is_valid")).collect()
        [Row(IS_VALID=True), Row(IS_VALID=False), Row(IS_VALID=None)]
    """
    c = _to_col_if_str(cell_id, "h3_is_valid_cell")
    return builtin("h3_is_valid_cell", _emit_ast=_emit_ast)(c)


@publicapi
def h3_latlng_to_cell(
    latitude: ColumnOrName,
    longitude: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the H3 cell ID for the given latitude, longitude, and resolution.

    Args:
        latitude (ColumnOrName): The latitude values.
        longitude (ColumnOrName): The longitude values.
        target_resolution (ColumnOrName): The target H3 resolution.

    Returns:
        Column: H3 cell ID for the given latitude, longitude, and resolution.

    Example::

        >>> df = session.create_dataframe([[52.516262, 13.377704, 8]], schema=["lat", "lng", "res"])
        >>> df.select(h3_latlng_to_cell(df["lat"], df["lng"], df["res"])).collect()
        [Row(H3_LATLNG_TO_CELL("LAT", "LNG", "RES")=613036919424548863)]
    """
    lat_col = _to_col_if_str(latitude, "h3_latlng_to_cell")
    lng_col = _to_col_if_str(longitude, "h3_latlng_to_cell")
    res_col = _to_col_if_str(target_resolution, "h3_latlng_to_cell")
    return builtin("h3_latlng_to_cell", _emit_ast=_emit_ast)(lat_col, lng_col, res_col)


@publicapi
def h3_latlng_to_cell_string(
    latitude: ColumnOrName,
    longitude: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the H3 cell ID string for the given latitude, longitude, and resolution.

    Args:
        latitude (ColumnOrName): The latitude values.
        longitude (ColumnOrName): The longitude values.
        target_resolution (ColumnOrName): The H3 resolution values (0-15).

    Returns:
        Column: H3 cell ID string for the given latitude, longitude, and resolution.

    Example::

        >>> df = session.create_dataframe([[52.516262, 13.377704, 8]], schema=["lat", "lng", "res"])
        >>> df.select(h3_latlng_to_cell_string("lat", "lng", "res")).collect()
        [Row(H3_LATLNG_TO_CELL_STRING("LAT", "LNG", "RES")='881f1d4887fffff')]
    """
    lat = _to_col_if_str(latitude, "h3_latlng_to_cell_string")
    lng = _to_col_if_str(longitude, "h3_latlng_to_cell_string")
    res = _to_col_if_str(target_resolution, "h3_latlng_to_cell_string")
    return builtin("h3_latlng_to_cell_string", _emit_ast=_emit_ast)(lat, lng, res)


@publicapi
def h3_point_to_cell(
    geography_point: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the H3 cell ID for a given geography point at the specified resolution.

    Args:
        geography_point (ColumnOrName): The geography points.
        target_resolution (ColumnOrName): The target H3 resolution (0-15).

    Returns:
        Column: H3 cell ID for the given geography point at the specified resolution.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.sql("SELECT ST_POINT(13.377704, 52.516262) as geography_point, 8 as resolution")
        >>> df.select(h3_point_to_cell(col("geography_point"), col("resolution"))).collect()
        [Row(H3_POINT_TO_CELL("GEOGRAPHY_POINT", "RESOLUTION")=613036919424548863)]
    """
    geography_point_c = _to_col_if_str(geography_point, "h3_point_to_cell")
    target_resolution_c = _to_col_if_str(target_resolution, "h3_point_to_cell")
    return builtin("h3_point_to_cell", _emit_ast=_emit_ast)(
        geography_point_c, target_resolution_c
    )


@publicapi
def h3_point_to_cell_string(
    geography_point: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """Returns the H3 cell ID string for a given geography point at the specified resolution.

    Args:
        geography_point (ColumnOrName): The geography point to convert to H3 cell.
        target_resolution (ColumnOrName): The target H3 resolution (0-15).

    Returns:
        Column: H3 cell ID string for the given geography point at the specified resolution.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.sql("SELECT ST_POINT(13.377704, 52.516262) as point, 8 as resolution")
        >>> df.select(h3_point_to_cell_string(col("point"), col("resolution"))).collect()
        [Row(H3_POINT_TO_CELL_STRING("POINT", "RESOLUTION")='881f1d4887fffff')]
    """
    geography_point_col = _to_col_if_str(geography_point, "h3_point_to_cell_string")
    target_resolution_col = _to_col_if_str(target_resolution, "h3_point_to_cell_string")
    return builtin("h3_point_to_cell_string", _emit_ast=_emit_ast)(
        geography_point_col, target_resolution_col
    )


@publicapi
def h3_try_coverage(
    geography_expression: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs that cover the given geography at the specified resolution.
    This function attempts to provide coverage of the geography using H3 cells, returning None
    if the operation cannot be performed.

    Args:
        geography_expression (ColumnOrName): The geography object to cover with H3 cells.
        target_resolution (ColumnOrName): The H3 resolution level (0-15) for the coverage.

    Returns:
        Column: An array of H3 cell IDs covering the geography or None if the operation cannot be performed.

    Example::
        >>> from snowflake.snowpark.functions import to_geography, lit
        >>> df = session.create_dataframe([
        ...     ("POLYGON((-122.4194 37.7749, -122.4094 37.7749, -122.4094 37.7849, -122.4194 37.7849, -122.4194 37.7749))",)
        ... ], schema=["geog"])
        >>> df.select(h3_try_coverage(to_geography(df["geog"]), lit(9)).alias("coverage")).collect()
        [Row(COVERAGE='[\\n  617700169957507071,\\n  617700169958031359,\\n  617700169958293503,\\n  617700169961701375,\\n  617700169961963519,\\n  617700169962487807,\\n  617700169963012095,\\n  617700169963798527,\\n  617700169964060671,\\n  617700169964322815,\\n  617700169964584959,\\n  617700169964847103,\\n  617700169965109247,\\n  617700169965371391,\\n  617700170001809407,\\n  617700170002857983,\\n  617700170017800191\\n]')]
    """
    geography_col = _to_col_if_str(geography_expression, "h3_try_coverage")
    resolution_col = _to_col_if_str(target_resolution, "h3_try_coverage")
    return builtin("h3_try_coverage", _emit_ast=_emit_ast)(
        geography_col, resolution_col
    )


@publicapi
def h3_try_coverage_strings(
    geography_expression: ColumnOrName,
    target_resolution: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns an array of H3 cell IDs as strings that cover the given geography at the specified resolution.
    This function attempts to provide coverage of the geography using H3 cells, returning the cell IDs as strings.

    Args:
        geography_expression (ColumnOrName): A geography expression to be covered by H3 cells
        target_resolution (ColumnOrName): The H3 resolution level for the coverage, ranging from 0 to 15

    Returns:
        Column: An array of H3 cell ID strings that cover the input geography

    Examples::

        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     "POLYGON((-122.4194 37.7749, -122.4094 37.7749, -122.4094 37.7849, -122.4194 37.7849, -122.4194 37.7749))"
        ... ], schema=["geog"])
        >>> df.select(h3_try_coverage_strings(to_geography(df["geog"]), lit(9)).alias("coverage")).collect()
        [Row(COVERAGE='[\\n  "89283082803ffff",\\n  "8928308280bffff",\\n  "8928308280fffff",\\n  "89283082843ffff",\\n  "89283082847ffff",\\n  "8928308284fffff",\\n  "89283082857ffff",\\n  "89283082863ffff",\\n  "89283082867ffff",\\n  "8928308286bffff",\\n  "8928308286fffff",\\n  "89283082873ffff",\\n  "89283082877ffff",\\n  "8928308287bffff",\\n  "89283082aa7ffff",\\n  "89283082ab7ffff",\\n  "89283082b9bffff"\\n]')]
    """
    g = _to_col_if_str(geography_expression, "h3_try_coverage_strings")
    r = _to_col_if_str(target_resolution, "h3_try_coverage_strings")
    return builtin("h3_try_coverage_strings", _emit_ast=_emit_ast)(g, r)


@publicapi
def h3_try_grid_distance(
    cell_id_1: ColumnOrName, cell_id_2: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the grid distance between two H3 cell IDs. Returns None if the input is invalid.

    Args:
        cell_id_1 (ColumnOrName): First H3 cell ID.
        cell_id_2 (ColumnOrName): Second H3 cell ID.

    Returns:
        Column: The grid distance between the two H3 cell IDs or None if the input is invalid.

    Example::

        >>> df = session.create_dataframe([[582046271372525567, 581883543651614719]], schema=["cell_id_1", "cell_id_2"])
        >>> df.select(h3_try_grid_distance(df["cell_id_1"], df["cell_id_2"]).alias("result")).collect()
        [Row(RESULT=None)]
    """
    cell_id_1 = _to_col_if_str(cell_id_1, "h3_try_grid_distance")
    cell_id_2 = _to_col_if_str(cell_id_2, "h3_try_grid_distance")
    return builtin("h3_try_grid_distance", _emit_ast=_emit_ast)(cell_id_1, cell_id_2)


@publicapi
def map_delete(
    map_col: ColumnOrName, *keys: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """Returns a map consisting of the input map with one or more keys removed.

    Args:
        map_col (ColumnOrName): The map used to remove keys.
        *keys (ColumnOrName): Keys to remove.

    Returns:
        Column: A map with the specified keys removed.

    Example::

        >>> from snowflake.snowpark.functions import col, lit, to_variant
        >>> df = session.sql(\"""
        ... SELECT {'a':1,'b':2,'c':3}::MAP(VARCHAR,NUMBER) as map_col
        ... union all
        ... SELECT {'c':3,'d':4,'e':5}::MAP(VARCHAR,NUMBER) as map_col
        ... \""")
        >>> df.select(to_variant(map_delete(col("map_col"), lit("c"), lit("d"))).alias("result")).collect()
        [Row(RESULT='{\\n  "a": 1,\\n  "b": 2\\n}'), Row(RESULT='{\\n  "e": 5\\n}')]

    """
    m = _to_col_if_str(map_col, "map_delete")
    ks = [_to_col_if_str(k, "map_delete") for k in keys]
    return builtin("map_delete", _emit_ast=_emit_ast)(m, *ks)


@publicapi
def map_insert(
    map_col: ColumnOrName,
    key: ColumnOrName,
    value: ColumnOrName,
    update_flag: Optional[ColumnOrName] = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns a map containing all key-value pairs from the source map as well as the new key-value pair.
    If the key already exists in the map, the value is updated with the new value unless update_flag is False.

    Args:
        map_col (ColumnOrName): The source map
        key (ColumnOrName): The key to insert or update
        value (ColumnOrName): The value to associate with the key
        update_flag (Optional[ColumnOrName]): A boolean flag indicating whether to update existing keys. If None or True, existing keys are updated. If False, existing keys are not updated.

    Returns:
        Column: A new map with the key-value pair inserted or updated

    Examples::
        >>> from snowflake.snowpark.functions import lit, to_variant, col
        >>> df = session.sql("SELECT {'a': 1, 'b': 2}::MAP(VARCHAR, NUMBER) as MAP_COL")
        >>> df.select(to_variant(map_insert(col("MAP_COL"), lit("c"), lit(3))).alias("RESULT")).collect()
        [Row(RESULT='{\\n  "a": 1,\\n  "b": 2,\\n  "c": 3\\n}')]

        # Example using update flag
        >>> from snowflake.snowpark.functions import lit, to_variant, col
        >>> df = session.sql("SELECT {'a': 1, 'b': 2}::MAP(VARCHAR, NUMBER) as MAP_COL")
        >>> df.select(to_variant(map_insert(col("MAP_COL"), lit("a"), lit(20), lit(True))).alias("RESULT")).collect()
        [Row(RESULT='{\\n  "a": 20,\\n  "b": 2\\n}')]
    """
    m = _to_col_if_str(map_col, "map_insert")
    k = _to_col_if_str(key, "map_insert")
    v = _to_col_if_str(value, "map_insert")
    uf = _to_col_if_str(update_flag, "map_insert") if update_flag is not None else None
    if uf is not None:
        return builtin("map_insert", _emit_ast=_emit_ast)(m, k, v, uf)
    else:
        return builtin("map_insert", _emit_ast=_emit_ast)(m, k, v)


@publicapi
def map_pick(
    map_col: ColumnOrName, *keys: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns a new map containing some of the key-value pairs from an existing map.

    To identify the key-value pairs to include in the new map, pass in the keys as arguments.
    If a specified key is not present in the input map, the key is ignored.

    Args:
        map_col (ColumnOrName): The map column to pick from
        *keys (ColumnOrName): Additional keys to pick

    Returns:
        Column: A new map containing the selected key-value pairs

    Examples::
        >>> from snowflake.snowpark.functions import  lit, to_variant, col
        >>> df = session.sql("SELECT {'a':1,'b':2,'c':3}::MAP(VARCHAR,NUMBER) as map_col")
        >>> df.select(to_variant(map_pick(df["map_col"], lit("a"), lit("b"))).alias("result")).collect()
        [Row(RESULT='{\\n  "a": 1,\\n  "b": 2\\n}')]

        # Examlpe sending an array of keys
        >>> from snowflake.snowpark.functions import map_pick, to_variant, col
        >>> df = session.sql("SELECT {'a':1,'b':2,'c':3}::MAP(VARCHAR,NUMBER) as map_col, ARRAY_CONSTRUCT('a','b') as keys_arr")
        >>> df.select(to_variant(map_pick(col("map_col"), col("keys_arr"))).alias("RESULT")).collect()
        [Row(RESULT='{\\n  "a": 1,\\n  "b": 2\\n}')]
    """
    m = _to_col_if_str(map_col, "map_pick")
    ks = [_to_col_if_str(k, "map_pick") for k in keys]
    return builtin("map_pick", _emit_ast=_emit_ast)(m, *ks)


@publicapi
def map_size(map_col: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the size of the input MAP. Returns None if the input column is not a MAP type.

    Args:
        map_col (ColumnOrName): The map values.

    Returns:
        Column: The size of the map.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.sql("SELECT {'a': 1, 'b': 2}::MAP(VARCHAR, NUMBER) as MAP_COL")
        >>> df.select(map_size(col("MAP_COL")).alias("MAP_SIZE")).collect()
        [Row(MAP_SIZE=2)]
    """
    c = _to_col_if_str(map_col, "map_size")
    return builtin("map_size", _emit_ast=_emit_ast)(c)


@publicapi
def st_aswkt(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the WKT (well-known text) representation of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY objects to convert to WKT format.

    Returns:
        Column: The WKT representation of the input geography or geometry objects.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     'POINT(-122.35 37.55)',
        ...     'LINESTRING(-124.20 42.00, -120.01 41.99)'
        ... ], schema=["g"])
        >>> df.select(st_aswkt(to_geography(col("g"))).alias("RESULT")).collect()
        [Row(RESULT='POINT(-122.35 37.55)'), Row(RESULT='LINESTRING(-124.2 42,-120.01 41.99)')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_aswkt")
    return builtin("st_aswkt", _emit_ast=_emit_ast)(c)


# Alias for st_aswkt
st_astext = st_aswkt


@publicapi
def st_azimuth(
    geography_or_geometry_origin: ColumnOrName,
    geography_or_geometry_target: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Calculates the azimuth (bearing) in radians from the origin point to the target point.
    The azimuth is measured clockwise from north and returned as a value between 0 and 2π.

    Args:
        geography_or_geometry_origin (ColumnOrName): The origin point as a GEOGRAPHY or GEOMETRY object
        geography_or_geometry_target (ColumnOrName): The target point as a GEOGRAPHY or GEOMETRY object

    Returns:
        Column: The azimuth in radians from origin to target point

    Examples::

        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POINT(0 1)", "POINT(0 0)"],
        ...     ["POINT(0 1)", "POINT(1 2)"]
        ... ], schema=["origin", "target"])
        >>> df.select(
        ...     st_azimuth(
        ...         to_geography(df["origin"]),
        ...         to_geography(df["target"])
        ...     ).alias("azimuth")
        ... ).collect()
        [Row(AZIMUTH=3.141592653589793), Row(AZIMUTH=0.785017383892913)]
    """
    origin_col = _to_col_if_str(geography_or_geometry_origin, "st_azimuth")
    target_col = _to_col_if_str(geography_or_geometry_target, "st_azimuth")
    return builtin("st_azimuth", _emit_ast=_emit_ast)(origin_col, target_col)


@publicapi
def st_buffer(
    geometry_expression: ColumnOrName, distance: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns a geometry that represents all points whose distance from the input geometry is less than or equal to the specified distance.

    Args:
        geometry_expression (ColumnOrName): The input geometry.
        distance (ColumnOrName): The buffer distance.

    Returns:
        Column: The buffered geometry.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geometry
        >>> df = session.create_dataframe([["POINT(0 0)", 1.0]], schema=["geometry", "distance"])
        >>> df.select(st_buffer(to_geometry(col("geometry")), col("distance")).alias("BUFFERED")).collect()
        [Row(BUFFERED='{\\n  "coordinates": [\\n    [\\n      [\\n        [\\n          1.000000000000000e+00,\\n          0.000000000000000e...        1.000000000000000e+00,\\n          0.000000000000000e+00\\n        ]\\n      ]\\n    ]\\n  ],\\n  "type": "MultiPolygon"\\n}')]
    """
    geometry_col = _to_col_if_str(geometry_expression, "st_buffer")
    distance_col = _to_col_if_str(distance, "st_buffer")
    return builtin("st_buffer", _emit_ast=_emit_ast)(geometry_col, distance_col)


@publicapi
def st_centroid(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the centroid of a GEOGRAPHY or GEOMETRY object as a POINT object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object

    Returns:
        Column: A POINT object representing the centroid of the input geometry

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POLYGON((10 10, 10 20, 20 20, 20 10, 10 10))"],
        ...     ["LINESTRING(0 0, 0 -2)"]
        ... ], schema=["geom"])
        >>> result = df.select(st_centroid(to_geography(df["geom"])).alias("centroid")).collect()
        >>> result
        [Row(CENTROID='{\\n  "coordinates": [\\n    1.500000000000002e+01,\\n    1.501481985543850e+01\\n  ],\\n  "type": "Point"\\n}'), Row(CENTROID='{\\n  "coordinates": [\\n    0.000000000000000e+00,\\n    -9.999999999999998e-01\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_centroid")
    return builtin("st_centroid", _emit_ast=_emit_ast)(c)


@publicapi
def st_collect(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns a GEOGRAPHY object that represents the collection of all input GEOGRAPHY objects.

    Args:
        geography_expression_1 (ColumnOrName): A GEOGRAPHY objects to collect
        geography_expression_2 (ColumnOrName, optional): An optional second GEOGRAPHY objects to collect

    Returns:
        Column: The collected GEOGRAPHY objects as a single GEOGRAPHY object

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     ['POINT(-180 -90)', 'POINT(-45 -45)'],
        ...     ['POINT(0 0)', 'POINT(-60 -60)'],
        ...     ['POINT(180 90)', 'POINT(45 45)']
        ... ], schema=["g1", "g2"])
        >>> df.select(st_collect(to_geography(col("g1")), to_geography(col("g2"))).alias("collected")).collect()
        [Row(COLLECTED='{\\n  "coordinates": [\\n    [\\n      -180,\\n      -90\\n    ],\\n    [\\n      -45,\\n      -45\\n    ]\\n  ],\\n  "type": "MultiPoint"\\n}'), Row(COLLECTED='{\\n  "coordinates": [\\n    [\\n      0,\\n      0\\n    ],\\n    [\\n      -60,\\n      -60\\n    ]\\n  ],\\n  "type": "MultiPoint"\\n}'), Row(COLLECTED='{\\n  "coordinates": [\\n    [\\n      180,\\n      90\\n    ],\\n    [\\n      45,\\n      45\\n    ]\\n  ],\\n  "type": "MultiPoint"\\n}')]

        # Example with a single argument
        >>> df2 = session.create_dataframe([
        ...     ['POINT(10 20)'],
        ...     ['POINT(30 40)'],
        ...     ['POINT(50 60)']
        ... ], schema=["g1"])
        >>> df2.select(st_collect(to_geography(col("g1"))).alias("COLLECTED")).collect()
        [Row(COLLECTED='{\\n  "coordinates": [\\n    [\\n      10,\\n      20\\n    ],\\n    [\\n      30,\\n      40\\n    ],\\n    [\\n      50,\\n      60\\n    ]\\n  ],\\n  "type": "MultiPoint"\\n}')]
    """
    c1 = _to_col_if_str(geography_expression_1, "st_collect")

    if geography_expression_2 is not None:
        c2 = _to_col_if_str(geography_expression_2, "st_collect")
        return builtin("st_collect", _emit_ast=_emit_ast)(c1, c2)
    else:
        return builtin("st_collect", _emit_ast=_emit_ast)(c1)


@publicapi
def st_contains(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns True if the first geography expression completely contains the second geography expression.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): The geography expression that potentially contains the second expression
        geography_or_geometry_expression_2 (ColumnOrName): The geography expression to test for containment within the first expression

    Returns:
        Column: A boolean column indicating whether the first geography contains the second

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((0 0, 3 0, 3 3, 0 3, 0 0))', 'POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))'],
        ...     ['POLYGON((-2 0, 0 2, 2 0, -2 0))', 'POLYGON((-1 0, 0 1, 1 0, -1 0))']
        ... ], schema=["g1", "g2"])
        >>> df.select(st_contains(to_geography(col("g1")), to_geography(col("g2"))).alias("contains_result")).collect()
        [Row(CONTAINS_RESULT=True), Row(CONTAINS_RESULT=False)]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_contains")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_contains")
    return builtin("st_contains", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_coveredby(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns TRUE if geography_expression_1 is completely covered by geography_expression_2.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A column or name representing the first geography expression
        geography_or_geometry_expression_2 (ColumnOrName): A column or name representing the second geography expression

    Returns:
        Column: A boolean column indicating whether the first geography is covered by the second

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((0 0, 3 0, 3 3, 0 3, 0 0))', 'POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))'],
        ...     ['POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))', 'POLYGON((0 0, 3 0, 3 3, 0 3, 0 0))']
        ... ], schema=["g1", "g2"])
        >>> df.select(st_coveredby(to_geography(col("g1")), to_geography(col("g2"))).alias("covered_by")).collect()
        [Row(COVERED_BY=False), Row(COVERED_BY=True)]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_coveredby")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_coveredby")
    return builtin("st_coveredby", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_covers(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns TRUE if the first geography completely covers the second geography.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A column containing the first geography object
        geography_or_geometry_expression_2 (ColumnOrName): A column containing the second geography object that may be covered by the first

    Returns:
        Column: A boolean column indicating whether the first geography covers the second

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     ('POLYGON((0 0, 3 0, 3 3, 0 3, 0 0))', 'POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))'),
        ...     ('POLYGON((-2 0, 0 2, 2 0, -2 0))', 'POLYGON((-1 0, 0 1, 1 0, -1 0))')
        ... ], schema=["g1", "g2"])
        >>> df.select(st_covers(to_geography(col("g1")), to_geography(col("g2"))).alias("result")).collect()
        [Row(RESULT=True), Row(RESULT=False)]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_covers")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_covers")
    return builtin("st_covers", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_difference(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the difference between two GEOGRAPHY objects. The result is a GEOGRAPHY object
    that represents the portion of the first geography that does not intersect with the second geography.

    Args:
        geography_expression_1 (ColumnOrName): GEOGRAPHY objects or a geography expression representing the first geography
        geography_expression_2 (ColumnOrName): GEOGRAPHY objects or a geography expression representing the second geography

    Returns:
        Column: GEOGRAPHY objects representing the difference between the two input geographies

    Examples::
        >>> from snowflake.snowpark.functions import to_geography, col
        >>> df = session.create_dataframe([
        ...     ["POLYGON((0 0, 1 0, 2 1, 1 2, 2 3, 1 4, 0 4, 0 0))", "POLYGON((3 0, 3 4, 2 4, 1 3, 2 2, 1 1, 2 0, 3 0))"]
        ... ], schema=["geog1", "geog2"])
        >>> df.select(st_difference(to_geography(col("geog1")), to_geography(col("geog2"))).alias("difference")).collect()
        [Row(DIFFERENCE='{\\n  "coordinates": [\\n    [\\n      [\\n        9.999999999999998e-01,\\n        1.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        1.500171359265506e+00\\n      ],\\n      [\\n        9.999999999999998e-01,\\n        2.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        2.500285598878384e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        3.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        3.500399838942360e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        4.000000000000000e+00\\n      ],\\n      [\\n        0.000000000000000e+00,\\n        4.000000000000000e+00\\n      ],\\n      [\\n        0.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        5.000571197534015e-01\\n      ],\\n      [\\n        9.999999999999998e-01,\\n        1.000000000000000e+00\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """
    c1 = _to_col_if_str(geography_expression_1, "st_difference")
    c2 = _to_col_if_str(geography_expression_2, "st_difference")
    return builtin("st_difference", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_dimension(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the dimension of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object

    Returns:
        Column: The dimension of the input object (0 for points, 1 for lines, 2 for polygons)

    Examples::
        >>> from snowflake.snowpark.functions import to_geometry
        >>> df = session.create_dataframe([
        ...     ['POINT(-122.35 37.55)'],
        ...     ['LINESTRING(-124.20 42.00, -120.01 41.99)'],
        ...     ['POLYGON((-124.20 42.00, -120.01 41.99, -121.1 42.01, -124.20 42.00))']
        ... ], schema=["geom"])
        >>> df.select(st_dimension(to_geometry(df["geom"])).alias("dimension")).collect()
        [Row(DIMENSION=0), Row(DIMENSION=1), Row(DIMENSION=2)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_dimension")
    return builtin("st_dimension", _emit_ast=_emit_ast)(c)


@publicapi
def st_interpolate(
    geography_expression: ColumnOrName,
    tolerance: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns a geography object with additional points interpolated along the edges of the input geography.

    Args:
        geography_expression (ColumnOrName): A geography data
        tolerance (ColumnOrName, optional): The maximum distance between interpolated points in meters

    Returns:
        Column: A geography object with interpolated points along its edges

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((2.365837 48.862456,-76.992874 39.009046,-16.091194 18.013997,2.365837 48.862456))']
        ... ], schema=["geog_wkt"])
        >>> df.select(st_interpolate(to_geography(df["geog_wkt"])).alias("interpolated")).collect()
        [Row(INTERPOLATED='{\\n  "coordinates": [\\n    [\\n      [\\n        2.365837000000000e+00,\\n        4.886245600000001e+01\\n      ...     ],\\n      [\\n        2.365837000000000e+00,\\n        4.886245600000001e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]

        >>> df.select(st_interpolate(to_geography(df["geog_wkt"]), lit(1000)).alias("interpolated_with_tolerance")).collect()
        [Row(INTERPOLATED_WITH_TOLERANCE='{\\n  "coordinates": [\\n    [\\n      [\\n        2.365837000000000e+00,\\n        4.886245600000...     ],\\n      [\\n        2.365837000000000e+00,\\n        4.886245600000001e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """

    geography_col = _to_col_if_str(geography_expression, "st_interpolate")

    if tolerance is None:
        return builtin("st_interpolate", _emit_ast=_emit_ast)(geography_col)
    else:
        tolerance_col = _to_col_if_str(tolerance, "st_interpolate")
        return builtin("st_interpolate", _emit_ast=_emit_ast)(
            geography_col, tolerance_col
        )


@publicapi
def st_intersection(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the intersection of two GEOGRAPHY objects. If the objects do not intersect, returns an empty geometry collection.

    Args:
        geography_expression_1 (ColumnOrName): A column containing GEOGRAPHY objects or a geography expression.
        geography_expression_2 (ColumnOrName): A column containing GEOGRAPHY objects or a geography expression.

    Returns:
        Column: A column containing the intersection of the two input GEOGRAPHY objects as a GEOGRAPHY object.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((0 0, 1 0, 2 1, 1 2, 2 3, 1 4, 0 4, 0 0))', 'POLYGON((3 0, 3 4, 2 4, 1 3, 2 2, 1 1, 2 0, 3 0))']
        ... ], schema=["geog1", "geog2"])
        >>> df.select(st_intersection(to_geography(df["geog1"]), to_geography(df["geog2"])).alias("intersection")).collect()
        [Row(INTERSECTION='{\\n  "coordinates": [\\n    [\\n      [\\n        [\\n          1.500000000000000e+00,\\n          5.000571197534015e-01\\n        ],\\n        [\\n          2.000000000000000e+00,\\n          1.000000000000000e+00\\n        ],\\n        [\\n          1.500000000000000e+00,\\n          1.500171359265506e+00\\n        ],\\n        [\\n          9.999999999999998e-01,\\n          1.000000000000000e+00\\n        ],\\n        [\\n          1.500000000000000e+00,\\n          5.000571197534015e-01\\n        ]\\n      ]\\n    ],\\n    [\\n      [\\n        [\\n          1.500000000000000e+00,\\n          2.500285598878384e+00\\n        ],\\n        [\\n          2.000000000000000e+00,\\n          3.000000000000000e+00\\n        ],\\n        [\\n          1.500000000000000e+00,\\n          3.500399838942360e+00\\n        ],\\n        [\\n          1.000000000000000e+00,\\n          3.000000000000000e+00\\n        ],\\n        [\\n          1.500000000000000e+00,\\n          2.500285598878384e+00\\n        ]\\n      ]\\n    ]\\n  ],\\n  "type": "MultiPolygon"\\n}')]
    """
    c1 = _to_col_if_str(geography_expression_1, "st_intersection")
    c2 = _to_col_if_str(geography_expression_2, "st_intersection")
    return builtin("st_intersection", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_intersection_agg(
    geography_column: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the intersection of all geography objects in a group as an aggregate function.

    Args:
        geography_column (ColumnOrName): A column containing geography objects to find the intersection of in a group.

    Returns:
        Column: A column containing the intersection of all geography objects in the group

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((10 10, 11 11, 11 10, 10 10))'],
        ...     ['POLYGON((10 10, 11 10, 10 11, 10 10))'],
        ...     ['POLYGON((10.5 10.5, 10 10, 11 10, 10.5 10.5))']
        ... ], schema=["g"])
        >>> df.select(st_intersection_agg(to_geography(df["g"])).alias("intersection")).collect()
        [Row(INTERSECTION='{\\n  "coordinates": [\\n    [\\n      [\\n        1.050000000000000e+01,\\n        1.050000000000000e+01\\n      ...     ],\\n      [\\n        1.050000000000000e+01,\\n        1.050000000000000e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """
    c = _to_col_if_str(geography_column, "st_intersection_agg")
    return builtin("st_intersection_agg", _emit_ast=_emit_ast)(c)


@publicapi
def st_intersects(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns True if the two GEOGRAPHY or GEOMETRY objects intersect (i.e. have any points in common), False otherwise.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A column containing GEOGRAPHY or GEOMETRY objects or a column name.
        geography_or_geometry_expression_2 (ColumnOrName): A column containing GEOGRAPHY or GEOMETRY objects or a column name.

    Returns:
        Column: A column of boolean values indicating whether the two geography objects intersect.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))"],
        ...     ["POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))", "POLYGON((2 2, 3 2, 3 3, 2 3, 2 2))"]
        ... ], schema=["geog1", "geog2"])
        >>> df.select(st_intersects(to_geography(df["geog1"]), to_geography(df["geog2"])).alias("intersects")).collect()
        [Row(INTERSECTS=True), Row(INTERSECTS=False)]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_intersects")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_intersects")
    return builtin("st_intersects", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_isvalid(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns TRUE if the input GEOGRAPHY or GEOMETRY object is valid, FALSE otherwise.

    Args:
        geography_or_geometry_expression (ColumnOrName): A column containing GEOGRAPHY or GEOMETRY objects to validate.

    Returns:
        Column: A column of boolean values indicating whether each geography or geometry object is valid.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([["POLYGON((-93.086 37.557,-86.699 37.497,-93.198 35.123,-93.086 37.557))"]],schema=["geom"])
        >>> df.select(st_isvalid(to_geography(df["geom"])).alias("is_valid")).collect()
        [Row(IS_VALID=True)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_isvalid")
    return builtin("st_isvalid", _emit_ast=_emit_ast)(c)


@publicapi
def st_length(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the length of a GEOGRAPHY or GEOMETRY object. The value is a REAL value, which represents the length:
        - For GEOGRAPHY input values, the length is in meters.
        - For GEOMETRY input values, the length is computed with the same units used to define the input coordinates.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY objects

    Returns:
        Column: Returns a REAL value, which represents the length:
            - For GEOGRAPHY input values, the length is in meters.
            - For GEOMETRY input values, the length is computed with the same units used to define the input coordinates.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     "LINESTRING(0 0, 1 1)",
        ...     "POINT(1 1)",
        ...     "POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))"
        ... ], schema=["geometry_col"])
        >>> df.select(st_length(to_geography(df["geometry_col"])).alias("length")).collect()
        [Row(LENGTH=157249.6280925079), Row(LENGTH=0.0), Row(LENGTH=0.0)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_length")
    return builtin("st_length", _emit_ast=_emit_ast)(c)


@publicapi
def st_makegeompoint(
    longitude: ColumnOrName, latitude: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Constructs a GEOMETRY object that represents a point with the specified longitude and latitude values.

    Args:
        longitude (ColumnOrName): A column or column name containing the longitude values
        latitude (ColumnOrName): A column or column name containing the latitude values

    Returns:
        Column: A column containing GEOMETRY objects representing points

    Examples::
        >>> df = session.create_dataframe([[-122.35, 37.55], [-74.006, 40.7128]], schema=["longitude", "latitude"])
        >>> df.select(st_makegeompoint(df["longitude"], df["latitude"]).alias("geom_point")).collect()
        [Row(GEOM_POINT='{\\n  "coordinates": [\\n    -1.223500000000000e+02,\\n    3.755000000000000e+01\\n  ],\\n  "type": "Point"\\n}'), Row(GEOM_POINT='{\\n  "coordinates": [\\n    -7.400600000000000e+01,\\n    4.071280000000000e+01\\n  ],\\n  "type": "Point"\\n}')]
    """
    longitude_col = _to_col_if_str(longitude, "st_makegeompoint")
    latitude_col = _to_col_if_str(latitude, "st_makegeompoint")
    return builtin("st_makegeompoint", _emit_ast=_emit_ast)(longitude_col, latitude_col)


@publicapi
def st_makeline(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns a LINESTRING geography object by connecting the input geography objects in the order they are passed to the function.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A GEOGRAPHY or GEOMETRY object that represents the first point or set of points in the line.
        geography_or_geometry_expression_2 (ColumnOrName): A GEOGRAPHY or GEOMETRY object that represents the second point or set of points in the line.

    Returns:
        Column: A LINESTRING geography object connecting the input geography objects.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POINT(37.0 45.0)", "POINT(38.5 46.5)"],
        ...     ["POINT(-122.306067 37.55412)", "MULTIPOINT((-122.32328 37.561801), (-122.325879 37.586852))"]
        ... ], schema=["geog1", "geog2"])
        >>> df.select(st_makeline(to_geography(df["geog1"]), to_geography(df["geog2"])).alias("makeline")).collect()
        [Row(MAKELINE='{\\n  "coordinates": [\\n    [\\n      37,\\n      45\\n    ],\\n    [\\n      38.5,\\n      46.5\\n    ]\\n  ],\\n  "type": "LineString"\\n}'), Row(MAKELINE='{\\n  "coordinates": [\\n    [\\n      -122.306067,\\n      37.55412\\n    ],\\n    [\\n      -122.32328,\\n      37.561801\\n    ],\\n    [\\n      -122.325879,\\n      37.586852\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_makeline")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_makeline")
    return builtin("st_makeline", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_makepolygon(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Creates a polygon from a linestring that represents the exterior ring.

    Args:
        geography_or_geometry_expression (ColumnOrName): A column or column name containing a GEOGRAPHY or GEOMETRY object representing a linestring that forms the exterior ring of the polygon.

    Returns:
        Column: A new column containing the polygon created from the input linestring.

    Examples::
        >>> from snowflake.snowpark.functions import to_geometry
        >>> df = session.create_dataframe([["LINESTRING(0.0 0.0, 1.0 0.0, 1.0 2.0, 0.0 2.0, 0.0 0.0)"]], schema=["linestring"])
        >>> df.select(st_makepolygon(to_geometry(df["linestring"])).alias("polygon")).collect()
        [Row(POLYGON='{\\n  "coordinates": [\\n    [\\n      [\\n        0.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        2.000000000000000e+00\\n      ],\\n      [\\n        0.000000000000000e+00,\\n        2.000000000000000e+00\\n      ],\\n      [\\n        0.000000000000000e+00,\\n        0.000000000000000e+00\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_makepolygon")
    return builtin("st_makepolygon", _emit_ast=_emit_ast)(c)


@publicapi
def st_makepolygonoriented(
    geography_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns a polygon with vertices oriented in a consistent direction (counter-clockwise for exterior rings, clockwise for interior rings).

    Args:
        geography_expression (ColumnOrName): The geography expression (typically a LINESTRING) to convert to an oriented polygon.

    Returns:
        Column: The oriented polygon geometry.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> import json
        >>> df = session.create_dataframe([
        ...     "LINESTRING(0.0 0.0, 1.0 0.0, 1.0 2.0, 0.0 2.0, 0.0 0.0)"
        ... ], schema=["linestring"])
        >>> result = df.select(st_makepolygonoriented(to_geography(col("linestring"))).alias("polygon")).collect()
        >>> assert json.loads(result[0]["POLYGON"]) == {
        ... "coordinates": [
        ...     [
        ...         [0, 0],
        ...         [1, 0],
        ...         [1, 2],
        ...         [0, 2],
        ...         [0, 0]
        ...     ]
        ... ],
        ... "type": "Polygon"
        ... }
    """
    c = _to_col_if_str(geography_expression, "st_makepolygonoriented")
    return builtin("st_makepolygonoriented", _emit_ast=_emit_ast)(c)


@publicapi
def st_makepoint(
    longitude: ColumnOrName, latitude: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Creates a GEOGRAPHY object that represents a point with the specified longitude and latitude.

    Args:
        longitude (ColumnOrName): The longitude values.
        latitude (ColumnOrName): The latitude values.

    Returns:
        Column: A GEOGRAPHY objects representing points.

    Example::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[37.5, 45.5], [-122.35, 37.55]], schema=["longitude", "latitude"])
        >>> df.select(st_makepoint(col("longitude"), col("latitude")).alias("point")).collect()
        [Row(POINT='{\\n  "coordinates": [\\n    3.750000000000000e+01,\\n    4.550000000000000e+01\\n  ],\\n  "type": "Point"\\n}'), Row(POINT='{\\n  "coordinates": [\\n    -1.223500000000000e+02,\\n    3.755000000000000e+01\\n  ],\\n  "type": "Point"\\n}')]
    """
    longitude_col = _to_col_if_str(longitude, "st_makepoint")
    latitude_col = _to_col_if_str(latitude, "st_makepoint")
    return builtin("st_makepoint", _emit_ast=_emit_ast)(longitude_col, latitude_col)


@publicapi
def st_disjoint(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns TRUE if the two GEOGRAPHY or GEOMETRY objects are disjoint (do not intersect). Returns FALSE otherwise.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A GEOGRAPHY or GEOMETRY object.
        geography_or_geometry_expression_2 (ColumnOrName): A GEOGRAPHY or GEOMETRY object.

    Returns:
        Column: Boolean values indicating whether the two geography or geometry objects are disjoint.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     ["POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON((3 3, 5 3, 5 5, 3 5, 3 3))"],
        ...     ["POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))", "POLYGON((1 1, 3 1, 3 3, 1 3, 1 1))"]
        ... ], schema=["geog1", "geog2"])
        >>> df.select(st_disjoint(to_geography(col("geog1")), to_geography(col("geog2"))).alias("disjoint")).collect()
        [Row(DISJOINT=True), Row(DISJOINT=False)]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_disjoint")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_disjoint")
    return builtin("st_disjoint", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_distance(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the minimum geodesic distance between two GEOGRAPHY objects or the Euclidean distance between two GEOMETRY objects.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A GEOGRAPHY or GEOMETRY objects.
        geography_or_geometry_expression_2 (ColumnOrName): A GEOGRAPHY or GEOMETRY objects.

    Returns:
        Column: The distance between the two geographic or geometric objects.

    Examples:
        >>> df = session.sql("select TO_GEOGRAPHY('POINT(0 0)') as point1, TO_GEOGRAPHY('POINT(1 0)') as point2")
        >>> df.select(st_distance(df.point1, df.point2).alias("distance")).collect()
        [Row(DISTANCE=111195.10117748393)]
    """
    geography_or_geometry_expression_1 = _to_col_if_str(
        geography_or_geometry_expression_1, "st_distance"
    )
    geography_or_geometry_expression_2 = _to_col_if_str(
        geography_or_geometry_expression_2, "st_distance"
    )
    return builtin("st_distance", _emit_ast=_emit_ast)(
        geography_or_geometry_expression_1, geography_or_geometry_expression_2
    )


@publicapi
def st_dwithin(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName,
    distance_in_meters: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns true if the distance between two GEOGRAPHY objects is within the specified distance in meters.

    Args:
        geography_expression_1 (ColumnOrName): The first geography expression to compare
        geography_expression_2 (ColumnOrName): The second geography expression to compare
        distance_in_meters (ColumnOrName): The maximum distance in meters for the comparison

    Returns:
        Column: A boolean column indicating whether the two geography objects are within the specified distance

    Examples:
        >>> from snowflake.snowpark.functions import st_makepoint, lit
        >>> df = session.create_dataframe([
        ...     [0.0, 0.0, 1.0, 0.0, 150000.0],
        ...     [0.0, 0.0, 2.0, 0.0, 150000.0]
        ... ], schema=["x1", "y1", "x2", "y2", "distance"])
        >>> df.select(
        ...     st_dwithin(
        ...         st_makepoint(df["x1"], df["y1"]),
        ...         st_makepoint(df["x2"], df["y2"]),
        ...         df["distance"]
        ...     ).alias("within_distance")
        ... ).collect()
        [Row(WITHIN_DISTANCE=True), Row(WITHIN_DISTANCE=False)]
    """
    c1 = _to_col_if_str(geography_expression_1, "st_dwithin")
    c2 = _to_col_if_str(geography_expression_2, "st_dwithin")
    c3 = _to_col_if_str(distance_in_meters, "st_dwithin")
    return builtin("st_dwithin", _emit_ast=_emit_ast)(c1, c2, c3)


@publicapi
def st_endpoint(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the last point of a LINESTRING or MULTILINESTRING geometry or geography object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A column containing LINESTRING or MULTILINESTRING geometry or geography data

    Returns:
        Column: A column containing the endpoint as a POINT geometry or geography object

    Examples:
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([['LINESTRING(1 1, 2 2, 3 3, 4 4)']], schema=["linestring"])
        >>> df.select(st_endpoint(to_geography(df["linestring"])).alias("endpoint")).collect()
        [Row(ENDPOINT='{\\n  "coordinates": [\\n    4.000000000000000e+00,\\n    4.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_endpoint")
    return builtin("st_endpoint", _emit_ast=_emit_ast)(c)


@publicapi
def st_envelope(geography_or_geometry_expression: ColumnOrName, _emit_ast=True):
    """
    Returns the minimum bounding box (envelope) that contains the input GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression: The GEOGRAPHY or GEOMETRY data.

    Returns:
        Column: The envelope as a GEOGRAPHY or GEOMETRY object.

    Example::

        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((-122.306067 37.55412, -122.32328 37.561801, -122.325879 37.586852, -122.306067 37.55412))'],
        ...     ['POINT(-122.32328 37.561801)'],
        ...     ['LINESTRING(-122.32328 37.561801, -122.32328 37.562001)']
        ... ], schema=["geom"])
        >>> df.select(st_envelope(to_geography(df["geom"])).alias("envelope")).collect()
        [Row(ENVELOPE='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.223258790000000e+02,\\n        3.755411999999995e+01\\n      ],\\n      [\\n        -1.223060670000000e+02,\\n        3.755411999999995e+01\\n      ],\\n      [\\n        -1.223060670000000e+02,\\n        3.758685200000006e+01\\n      ],\\n      [\\n        -1.223258790000000e+02,\\n        3.758685200000006e+01\\n      ],\\n      [\\n        -1.223258790000000e+02,\\n        3.755411999999995e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}'), Row(ENVELOPE='{\\n  "coordinates": [\\n    -1.223232800000000e+02,\\n    3.756180100000000e+01\\n  ],\\n  "type": "Point"\\n}'), Row(ENVELOPE='{\\n  "coordinates": [\\n    [\\n      -1.223232800000000e+02,\\n      3.756180099999997e+01\\n    ],\\n    [\\n      -1.223232800000000e+02,\\n      3.756200100000003e+01\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_envelope")
    return builtin("st_envelope", _emit_ast=_emit_ast)(c)


@publicapi
def st_geohash(
    geography_or_geometry_expression: ColumnOrName,
    precision: ColumnOrName = None,
    _emit_ast: bool = True,
):
    """
    Returns the geohash for a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object for which to calculate the geohash
        precision (ColumnOrName, optional): The precision of the geohash. If not specified, uses the default precision

    Returns:
        Column: A string representing the geohash of the input geography or geometry object

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([["POINT(-122.306100 37.554162)"]], schema=["geom"])
        >>> df.select(st_geohash(to_geography(df["geom"])).alias("geohash")).collect()
        [Row(GEOHASH='9q9j8ue2v71y5zzy0s4q')]

        >>> df2 = session.create_dataframe([["POINT(-122.306100 37.554162)"]], schema=["geom"])
        >>> df2.select(st_geohash(to_geography(df2["geom"]), lit(5)).alias("geohash")).collect()
        [Row(GEOHASH='9q9j8')]
    """
    col = _to_col_if_str(geography_or_geometry_expression, "st_geohash")

    if precision is not None:
        precision_col = _to_col_if_str(precision, "st_geohash")
        return builtin("st_geohash", _emit_ast=_emit_ast)(col, precision_col)
    else:
        return builtin("st_geohash", _emit_ast=_emit_ast)(col)


@publicapi
def st_geomfromgeohash(
    geohash: ColumnOrName, precision: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Constructs a GEOMETRY object from a geohash string.

    Args:
        geohash (ColumnOrName): A column or string containing the geohash value
        precision (ColumnOrName, optional): A column or value specifying the precision level for the geohash conversion

    Returns:
        Column: A GEOMETRY object representing the polygon area covered by the geohash

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["9q9j8ue2v71y5zzy0s4q"], ["9q9j8u"]], schema=["geohash"])
        >>> df.select(st_geomfromgeohash(col("geohash")).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.223061000000001e+02,\\n        3.755416199999996e+01\\n      ],\\n      [\\n        -1.223061000000001e+02,\\n        3.755416200000012e+01\\n      ],\\n      [\\n        -1.223060999999998e+02,\\n        3.755416200000012e+01\\n      ],\\n      [\\n        -1.223060999999998e+02,\\n        3.755416199999996e+01\\n      ],\\n      [\\n        -1.223061000000001e+02,\\n        3.755416199999996e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}'), Row(GEOMETRY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.223107910156250e+02,\\n        3.755126953125000e+01\\n      ],\\n      [\\n        -1.223107910156250e+02,\\n        3.755676269531250e+01\\n      ],\\n      [\\n        -1.222998046875000e+02,\\n        3.755676269531250e+01\\n      ],\\n      [\\n        -1.222998046875000e+02,\\n        3.755126953125000e+01\\n      ],\\n      [\\n        -1.223107910156250e+02,\\n        3.755126953125000e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]

        >>> df2 = session.create_dataframe([["9q9j8ue2v71y5zzy0s4q"]], schema=["geohash"])
        >>> df2.select(st_geomfromgeohash(col("geohash"), lit(6)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.223107910156250e+02,\\n        3.755126953125000e+01\\n      ],\\n      [\\n        -1.223107910156250e+02,\\n        3.755676269531250e+01\\n      ],\\n      [\\n        -1.222998046875000e+02,\\n        3.755676269531250e+01\\n      ],\\n      [\\n        -1.222998046875000e+02,\\n        3.755126953125000e+01\\n      ],\\n      [\\n        -1.223107910156250e+02,\\n        3.755126953125000e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """
    geohash_col = _to_col_if_str(geohash, "st_geomfromgeohash")

    if precision is None:
        return builtin("st_geomfromgeohash", _emit_ast=_emit_ast)(geohash_col)
    else:
        precision_col = _to_col_if_str(precision, "st_geomfromgeohash")
        return builtin("st_geomfromgeohash", _emit_ast=_emit_ast)(
            geohash_col, precision_col
        )


@publicapi
def st_geompointfromgeohash(geohash: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns a GEOMETRY object that represents a point constructed from a geohash string.

    Args:
        geohash (ColumnOrName): A column or string representing the geohash value to convert to a geometry point

    Returns:
        Column: A GEOMETRY object representing the point decoded from the geohash

    Examples::
        >>> df = session.create_dataframe([['9q9j8ue2v71y5zzy0s4q'], ['9q9hpyb25d']], schema=["geohash"])
        >>> df.select(st_geompointfromgeohash(df["geohash"]).alias("geometry_point")).collect()
        [Row(GEOMETRY_POINT='{\\n  "coordinates": [\\n    -1.223061000000001e+02,\\n    3.755416199999996e+01\\n  ],\\n  "type": "Point"\\n}'), Row(GEOMETRY_POINT='{\\n  "coordinates": [\\n    -1.220026749372482e+02,\\n    3.730271726846695e+01\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(geohash, "st_geompointfromgeohash")
    return builtin("st_geompointfromgeohash", _emit_ast=_emit_ast)(c)


@publicapi
def st_hausdorffdistance(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the Hausdorff distance between two GEOGRAPHY objects.

    Args:
        geography_expression_1 (ColumnOrName): A column containing GEOGRAPHY objects or a geography expression.
        geography_expression_2 (ColumnOrName): A column containing GEOGRAPHY objects or a geography expression.

    Returns:
        Column: A column containing the Hausdorff distance between the two geography objects.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ("POINT(0 0)", "POINT(0 1)"),
        ...     ("POLYGON((-1 0, 0 1, 1 0, 0 -1, -1 0))", "POLYGON((-1 0, 0 1, 2 0, 0 -1, -1 0))")
        ... ], schema=["geog1", "geog2"])
        >>> df.select(st_hausdorffdistance(to_geography(df["geog1"]), to_geography(df["geog2"]))).collect()
        [Row(ST_HAUSDORFFDISTANCE(TO_GEOGRAPHY("GEOG1"), TO_GEOGRAPHY("GEOG2"))=1.0), Row(ST_HAUSDORFFDISTANCE(TO_GEOGRAPHY("GEOG1"), TO_GEOGRAPHY("GEOG2"))=1.0)]
    """
    c1 = _to_col_if_str(geography_expression_1, "st_hausdorffdistance")
    c2 = _to_col_if_str(geography_expression_2, "st_hausdorffdistance")
    return builtin("st_hausdorffdistance", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_npoints(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the number of points in a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY objects.

    Returns:
        Column: The number of points in the input object.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geometry
        >>> df = session.create_dataframe([
        ...     ['POINT(66 12)'],
        ...     ['POLYGON((17 17, 17 30, 30 30, 30 17, 17 17))'],
        ...     ['LINESTRING(40 60, 50 50, 60 40)']
        ... ], schema=["geom"])
        >>> df.select(st_npoints(to_geometry(df["geom"])).alias("npoints")).collect()
        [Row(NPOINTS=1), Row(NPOINTS=5), Row(NPOINTS=3)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_npoints")
    return builtin("st_npoints", _emit_ast=_emit_ast)(c)


# Alias for st_npoints
st_numpoints = st_npoints


@publicapi
def st_perimeter(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the perimeter of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY objects

    Returns:
        Column: The perimeter of the input geography or geometry object

    Examples::
        >>> from snowflake.snowpark.functions import to_geometry
        >>> df = session.create_dataframe([
        ...     "POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))",
        ...     "POINT(1 1)",
        ...     "LINESTRING(0 0, 1 1)"
        ... ], schema=["geometry"])
        >>> df.select(st_perimeter(to_geometry(df["geometry"])).alias("perimeter")).collect()
        [Row(PERIMETER=4.0), Row(PERIMETER=0.0), Row(PERIMETER=0.0)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_perimeter")
    return builtin("st_perimeter", _emit_ast=_emit_ast)(c)


@publicapi
def st_pointn(
    geography_or_geometry_expression: ColumnOrName,
    index: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the Nth point in a LINESTRING. Points are indexed starting from 1.
    Negative values are counted backwards from the end of the LINESTRING, where -1 is the last point.

    Args:
        geography_or_geometry_expression (ColumnOrName): LINESTRING values in GEOGRAPHY or GEOMETRY format
        index (ColumnOrName): The 1-based index of the point to return. Negative values count from the end

    Returns:
        Column: The Nth point as a POINT object

    Examples::
        >>> from snowflake.snowpark.functions import to_geography, to_geometry, lit
        >>> df = session.create_dataframe([["LINESTRING(1 1, 2 2, 3 3, 4 4)"]], schema=["linestring"])
        >>> df.select(st_pointn(to_geography(df["linestring"]), lit(2)).alias("point")).collect()
        [Row(POINT='{\\n  "coordinates": [\\n    2.000000000000000e+00,\\n    2.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]
        >>> df.select(st_pointn(to_geometry(df["linestring"]), lit(-2)).alias("point")).collect()
        [Row(POINT='{\\n  "coordinates": [\\n    3.000000000000000e+00,\\n    3.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]
    """
    geography_or_geometry_col = _to_col_if_str(
        geography_or_geometry_expression, "st_pointn"
    )
    index_col = _to_col_if_str(index, "st_pointn")
    return builtin("st_pointn", _emit_ast=_emit_ast)(
        geography_or_geometry_col, index_col
    )


@publicapi
def st_setsrid(
    geometry_expression: ColumnOrName, srid: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Sets the spatial reference identifier (SRID) for a geometry object.

    Args:
        geometry_expression (ColumnOrName): A geometry object or column containing geometry data
        srid (ColumnOrName): The spatial reference identifier to set for the geometry

    Returns:
        Column: A new geometry object with the specified SRID

    Examples::
        >>> from snowflake.snowpark.functions import to_geometry, lit
        >>> df = session.create_dataframe([["POINT(13 51)"]], schema=["geometry_wkt"])
        >>> df.select(st_setsrid(to_geometry(df["geometry_wkt"]), lit(4326)).alias("result")).collect()
        [Row(RESULT='{\\n  "coordinates": [\\n    1.300000000000000e+01,\\n    5.100000000000000e+01\\n  ],\\n  "type": "Point"\\n}')]
    """
    geometry_col = _to_col_if_str(geometry_expression, "st_setsrid")
    srid_col = _to_col_if_str(srid, "st_setsrid")
    return builtin("st_setsrid", _emit_ast=_emit_ast)(geometry_col, srid_col)


@publicapi
def st_simplify(
    geography_or_geometry_expression: ColumnOrName,
    tolerance: ColumnOrName,
    preserve_collapsed: ColumnOrName = None,
    _emit_ast: bool = True,
):
    """
    Returns a simplified version of the input GEOGRAPHY or GEOMETRY object by removing points that are deemed unnecessary for the shape.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object to be simplified.
        tolerance (ColumnOrName): The tolerance value used for simplification. Points closer than this distance may be removed.
        preserve_collapsed (ColumnOrName, optional): A boolean value indicating whether to preserve collapsed geometries. Defaults to None.

    Returns:
        Column: A simplified GEOGRAPHY or GEOMETRY object.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography, to_geometry, lit
        >>> df1 = session.create_dataframe([
        ...     ["LINESTRING(-122.306067 37.55412, -122.32328 37.561801, -122.325879 37.586852)"]
        ... ], schema=["geog_wkt"])
        >>> df1.select(st_simplify(to_geography(df1["geog_wkt"]), lit(1000)).alias("simplified")).collect()
        [Row(SIMPLIFIED='{\\n  "coordinates": [\\n    [\\n      -1.223060670000000e+02,\\n      3.755412000000000e+01\\n    ],\\n    [\\n      -1.223258790000000e+02,\\n      3.758685200000001e+01\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]

        >>> df2 = session.create_dataframe([
        ...     ["LINESTRING(1100 1100, 2500 2100, 3100 3100, 4900 1100, 3100 1900)"]
        ... ], schema=["geom_wkt"])
        >>> df2.select(st_simplify(to_geometry(df2["geom_wkt"]), lit(500)).alias("simplified")).collect()
        [Row(SIMPLIFIED='{\\n  "coordinates": [\\n    [\\n      1.100000000000000e+03,\\n      1.100000000000000e+03\\n    ],\\n    [\\n      ...0000000e+03\\n    ],\\n    [\\n      3.100000000000000e+03,\\n      1.900000000000000e+03\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]

        >>> df3 = session.create_dataframe([
        ...     ["LINESTRING(-122.306067 37.55412, -122.32328 37.561801, -122.325879 37.586852)"]
        ... ], schema=["geog_wkt"])
        >>> df3.select(st_simplify(to_geography(df3["geog_wkt"]), lit(1000), lit(True)).alias("simplified")).collect()
        [Row(SIMPLIFIED='{\\n  "coordinates": [\\n    [\\n      -1.223060670000000e+02,\\n      3.755412000000000e+01\\n    ],\\n    [\\n      -1.223258790000000e+02,\\n      3.758685200000001e+01\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]
    """
    col = _to_col_if_str(geography_or_geometry_expression, "st_simplify")
    tolerance_col = _to_col_if_str(tolerance, "st_simplify")

    if preserve_collapsed is not None:
        preserve_collapsed_col = _to_col_if_str(preserve_collapsed, "st_simplify")
        return builtin("st_simplify", _emit_ast=_emit_ast)(
            col, tolerance_col, preserve_collapsed_col
        )
    else:
        return builtin("st_simplify", _emit_ast=_emit_ast)(col, tolerance_col)


@publicapi
def st_srid(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the spatial reference system identifier (SRID) for a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object

    Returns:
        Column: The SRID of the input GEOGRAPHY or GEOMETRY object

    Examples::
        >>> from snowflake.snowpark.functions import st_makepoint
        >>> df = session.create_dataframe([[37.5, 45.5]], schema=["x", "y"])
        >>> df.select(st_srid(st_makepoint(df["x"], df["y"])).alias("srid")).collect()
        [Row(SRID=4326)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_srid")
    return builtin("st_srid", _emit_ast=_emit_ast)(c)


@publicapi
def st_startpoint(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the first point of a LINESTRING geography or geometry object as a POINT object.

    Args:
        geography_or_geometry_expression (ColumnOrName): The LINESTRING geography or geometry object

    Returns:
        Column: The POINT objects representing the start point of the input LINESTRING

    Examples::
        >>> from snowflake.snowpark.functions import to_geography, to_geometry
        >>> df_geography = session.create_dataframe([["LINESTRING(1 1, 2 2, 3 3, 4 4)"]], schema=["linestring"])
        >>> df_geography.select(st_startpoint(to_geography(df_geography["linestring"])).alias("startpoint")).collect()
        [Row(STARTPOINT='{\\n  "coordinates": [\\n    1.000000000000000e+00,\\n    1.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]
        >>> df_geometry = session.create_dataframe([["LINESTRING(1 1, 2 2, 3 3, 4 4)"]], schema=["linestring"])
        >>> df_geometry.select(st_startpoint(to_geometry(df_geometry["linestring"])).alias("startpoint")).collect()
        [Row(STARTPOINT='{\\n  "coordinates": [\\n    1.000000000000000e+00,\\n    1.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_startpoint")
    return builtin("st_startpoint", _emit_ast=_emit_ast)(c)


@publicapi
def st_symdifference(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the symmetric difference of two GEOGRAPHY objects. The symmetric difference consists of all points that are in either geography but not in both.

    Args:
        geography_expression_1 (ColumnOrName): A GEOGRAPHY object or a string representation of a geography.
        geography_expression_2 (ColumnOrName): A GEOGRAPHY object or a string representation of a geography.

    Returns:
        Column: A GEOGRAPHY object representing the symmetric difference of the two input geographies.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POLYGON((0 0, 1 0, 2 1, 1 2, 2 3, 1 4, 0 4, 0 0))", "POLYGON((3 0, 3 4, 2 4, 1 3, 2 2, 1 1, 2 0, 3 0))"]
        ... ], schema=["geog1", "geog2"])
        >>> result = df.select(st_symdifference(to_geography(df["geog1"]), to_geography(df["geog2"])).alias("symmetric_difference")).collect()
        >>> # Returns a MultiPolygon representing the symmetric difference
    """
    c1 = _to_col_if_str(geography_expression_1, "st_symdifference")
    c2 = _to_col_if_str(geography_expression_2, "st_symdifference")
    return builtin("st_symdifference", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_transform(
    geometry_expression: ColumnOrName,
    to_srid: ColumnOrName,
    from_srid: ColumnOrName = None,
    _emit_ast: bool = True,
):
    """
    Transforms a geometry from one spatial reference system (SRS) to another using SRID (Spatial Reference System Identifier) values.

    Args:
        geometry_expression (ColumnOrName): A column containing geometry objects to transform
        to_srid (ColumnOrName): The target spatial reference system identifier to transform the geometry to
        from_srid (ColumnOrName, optional): The source spatial reference system identifier. If None, uses the geometry's existing SRID

    Returns:
        Column: A column containing the transformed geometry objects

    Examples::
        >>> from snowflake.snowpark import Row
        >>> from snowflake.snowpark.functions import to_geometry, lit

        >>> df = session.create_dataframe([["POINT(389866.35 5819003.03)"]], schema=["geom_wkt"])
        >>> result1 = df.select(st_transform(st_setsrid(to_geometry(df["geom_wkt"]), lit(32617)), lit(3857)).alias("transformed")).collect()
        >>> assert result1 == [Row(TRANSFORMED='{\\n  "coordinates": [\\n    -9.197531022388615e+06,\\n    6.892872198680114e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> result2 = df.select(st_transform(to_geometry(df["geom_wkt"]), lit(32633), lit(3857)).alias("transformed")).collect()
        >>> assert result2 == [Row(TRANSFORMED='{\\n  "coordinates": [\\n    -3.861449042853381e+05,\\n    5.185433920948020e+06\\n  ],\\n  "type": "Point"\\n}')]
    """
    geometry_col = _to_col_if_str(geometry_expression, "st_transform")

    if from_srid is not None:
        from_srid_col = _to_col_if_str(from_srid, "st_transform")
        to_srid_col = _to_col_if_str(to_srid, "st_transform")
        return builtin("st_transform", _emit_ast=_emit_ast)(
            geometry_col, from_srid_col, to_srid_col
        )
    else:
        to_srid_col = _to_col_if_str(to_srid, "st_transform")
        return builtin("st_transform", _emit_ast=_emit_ast)(geometry_col, to_srid_col)


@publicapi
def st_union(
    geography_expression_1: ColumnOrName,
    geography_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the union of two GEOGRAPHY objects as a single GEOGRAPHY object.

    Args:
        geography_expression_1 (ColumnOrName): A GEOGRAPHY object.
        geography_expression_2 (ColumnOrName): A GEOGRAPHY object.

    Returns:
        Column: The union of the two input GEOGRAPHY objects.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POLYGON((0 0, 1 0, 2 1, 1 2, 2 3, 1 4, 0 4, 0 0))', 'POLYGON((3 0, 3 4, 2 4, 1 3, 2 2, 1 1, 2 0, 3 0))']
        ... ], schema=["geog1", "geog2"])
        >>> result = df.select(st_union(to_geography(df["geog1"]), to_geography(df["geog2"])).alias("union_result")).collect()
        >>> # [Row(UNION_RESULT='{\\n  "coordinates": [\\n    [\\n      [\\n        3.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        3.000000000000000e+00,\\n        4.000000000000000e+00\\n      ],\\n      [\\n        2.000000000000000e+00,\\n        4.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        3.500399838942360e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        4.000000000000000e+00\\n      ],\\n      [\\n        0.000000000000000e+00,\\n        4.000000000000000e+00\\n      ],\\n      [\\n        0.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        1.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        5.000571197534015e-01\\n      ],\\n      [\\n        2.000000000000000e+00,\\n        0.000000000000000e+00\\n      ],\\n      [\\n        3.000000000000000e+00,\\n        0.000000000000000e+00\\n      ]\\n    ],\\n    [\\n      [\\n        1.500000000000000e+00,\\n        1.500171359265506e+00\\n      ],\\n      [\\n        9.999999999999998e-01,\\n        2.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        2.500285598878384e+00\\n      ],\\n      [\\n        2.000000000000000e+00,\\n        2.000000000000000e+00\\n      ],\\n      [\\n        1.500000000000000e+00,\\n        1.500171359265506e+00\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """
    c1 = _to_col_if_str(geography_expression_1, "st_union")
    c2 = _to_col_if_str(geography_expression_2, "st_union")
    return builtin("st_union", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_union_agg(geography_column: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the union of all geography objects in a group as a single geography object.

    Args:
        geography_column (ColumnOrName): The geography objects to union.

    Returns:
        Column: The union of all geography objects in the group.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POINT(1 1)'],
        ...     ['POINT(0 1)'],
        ...     ['LINESTRING(0 0, 0 1)'],
        ...     ['POLYGON((10 10, 11 11, 11 10, 10 10))']
        ... ], schema=["g"])
        >>> df.select(st_union_agg(to_geography(df["g"])).alias("union_result")).collect()
        [Row(UNION_RESULT='{\\n  "geometries": [\\n    {\\n      "coordinates": [\\n        9.999999999999998e-01,\\n        1.0000000000000...00000000000000e+01\\n          ]\\n        ]\\n      ],\\n      "type": "Polygon"\\n    }\\n  ],\\n  "type": "GeometryCollection"\\n}')]
    """
    c = _to_col_if_str(geography_column, "st_union_agg")
    return builtin("st_union_agg", _emit_ast=_emit_ast)(c)


@publicapi
def st_within(
    geography_or_geometry_expression_1: ColumnOrName,
    geography_or_geometry_expression_2: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns TRUE if the first GEOGRAPHY object is completely inside the second GEOGRAPHY object.

    Args:
        geography_or_geometry_expression_1 (ColumnOrName): A GEOGRAPHY or GEOMETRY object to test if it's within the second object.
        geography_or_geometry_expression_2 (ColumnOrName): A GEOGRAPHY or GEOMETRY object that may contain the first object.

    Returns:
        Column: Boolean value indicating whether the first geography is within the second geography.

    Examples::
        >>> df = session.create_dataframe([
        ...     ('POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))', 'POLYGON((0 0, 3 0, 3 3, 0 3, 0 0))'),
        ...     ('POINT(1.5 1.5)', 'POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))')
        ... ], schema=["g1", "g2"])
        >>> from snowflake.snowpark.functions import to_geography
        >>> df.select(st_within(to_geography(df["g1"]), to_geography(df["g2"])).alias("within")).collect()
        [Row(WITHIN=True), Row(WITHIN=True)]
    """
    c1 = _to_col_if_str(geography_or_geometry_expression_1, "st_within")
    c2 = _to_col_if_str(geography_or_geometry_expression_2, "st_within")
    return builtin("st_within", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def st_x(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the X coordinate of a POINT geometry or geography object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A POINT geometry or geography objects.

    Returns:
        Column: The X coordinate value as a numeric column.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit, st_makepoint, to_geography
        >>> from snowflake.snowpark.functions import st_makepoint, to_geography
        >>> df = session.create_dataframe([[37.5, 45.5], [40.0, 60.0]], schema=["x", "y"])
        >>> df.select(st_x(to_geography(st_makepoint(df["x"], df["y"]))).alias("x_coordinate")).collect()
        [Row(X_COORDINATE=37.5), Row(X_COORDINATE=40.0)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_x")
    return builtin("st_x", _emit_ast=_emit_ast)(c)


@publicapi
def st_xmax(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the maximum X coordinate of the bounding box of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object.

    Returns:
        Column: The maximum X coordinate values.

    Examples::
        >>> from snowflake.snowpark.functions import col, to_geography
        >>> df = session.create_dataframe([
        ...     ['POINT(-60 30)'],
        ...     ['POINT(180 0)'],
        ...     ['LINESTRING(-60 30, 60 30)']
        ... ], schema=["geom"])
        >>> df.select(st_xmax(to_geography(df["geom"])).alias("xmax")).collect()
        [Row(XMAX=-59.99999999999999), Row(XMAX=180.0), Row(XMAX=60.00000000000002)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_xmax")
    return builtin("st_xmax", _emit_ast=_emit_ast)(c)


@publicapi
def st_xmin(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the minimum X coordinate of a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object.

    Returns:
        Column: The minimum X coordinate values.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POINT(-180 0)"],
        ...     ["POINT(180 0)"],
        ...     ["LINESTRING(-60 30, 60 30)"]
        ... ], schema=["geom"])
        >>> df.select(st_xmin(to_geography(df["geom"])).alias("xmin")).collect()
        [Row(XMIN=-180.0), Row(XMIN=-180.0), Row(XMIN=-60.00000000000002)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_xmin")
    return builtin("st_xmin", _emit_ast=_emit_ast)(c)


@publicapi
def st_y(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the Y coordinate of a POINT, or None if the input is not a POINT.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object representing points.

    Returns:
        Column: The Y coordinate values as floating-point numbers.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> from snowflake.snowpark.functions import st_makepoint
        >>> df = session.create_dataframe([[37.5, 45.5], [40.0, 60.0]], schema=["x", "y"])
        >>> df.select(st_y(to_geography(st_makepoint(df["x"], df["y"]))).alias("y_coord")).collect()
        [Row(Y_COORD=45.5), Row(Y_COORD=60.0)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_y")
    return builtin("st_y", _emit_ast=_emit_ast)(c)


@publicapi
def st_ymax(
    geography_or_geometry_expression: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Returns the maximum Y coordinate of the input GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object.

    Returns:
        Column: The maximum Y coordinate value.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ["POINT(-180 0)"],
        ...     ["POINT(180 0)"],
        ...     ["LINESTRING(-60 30,60 30)"],
        ...     ["LINESTRING(-60 -30,60 -30)"]
        ... ], schema=["geog"])
        >>> df.select(st_ymax(to_geography(df["geog"])).alias("ymax")).collect()
        [Row(YMAX=0.0), Row(YMAX=0.0), Row(YMAX=49.106605350869174), Row(YMAX=-29.999999999999943)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_ymax")
    return builtin("st_ymax", _emit_ast=_emit_ast)(c)


@publicapi
def st_ymin(geography_or_geometry_expression, _emit_ast: bool = True):
    """
    Returns the minimum Y coordinate (latitude) of all points in a GEOGRAPHY or GEOMETRY object.

    Args:
        geography_or_geometry_expression (ColumnOrName): A GEOGRAPHY or GEOMETRY object.

    Returns:
        Column: The minimum Y coordinate value.

    Examples::
        >>> from snowflake.snowpark.functions import to_geography
        >>> df = session.create_dataframe([
        ...     ['POINT(-180 0)'],
        ...     ['POINT(180 0)'],
        ...     ['LINESTRING(-60 30, 60 30)'],
        ...     ['LINESTRING(-60 -30, 60 -30)']
        ... ], schema=["geometry"])
        >>> df.select(st_ymin(to_geography(df["geometry"])).alias("ymin")).collect()
        [Row(YMIN=0.0), Row(YMIN=0.0), Row(YMIN=29.999999999999943), Row(YMIN=-49.106605350869174)]
    """
    c = _to_col_if_str(geography_or_geometry_expression, "st_ymin")
    return builtin("st_ymin", _emit_ast=_emit_ast)(c)


@publicapi
def st_geogfromgeohash(
    geohash: ColumnOrName, precision: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Constructs a GEOGRAPHY object from a geohash string.

    Args:
        geohash (ColumnOrName): The geohash value.
        precision (ColumnOrName, optional): The precision level for the geohash conversion.

    Returns:
        Column: A GEOGRAPHY object representing the polygon area covered by the geohash.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["9q9j8ue2v71y5zzy0s4q"], ["9q9hpvs0d0uy"]], schema=["geohash"])
        >>> df.select(st_geogfromgeohash(col("geohash")).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.223061000000001e+02,\\n        3.755416199999996e+01\\n      ],\\n      [\\n        -1.223061000000001e+02,\\n        3.755416200000012e+01\\n      ],\\n      [\\n        -1.223060999999998e+02,\\n        3.755416200000012e+01\\n      ],\\n      [\\n        -1.223060999999998e+02,\\n        3.755416199999996e+01\\n      ],\\n      [\\n        -1.223061000000001e+02,\\n        3.755416199999996e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}'), Row(GEOGRAPHY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.219975884631276e+02,\\n        3.729592826217413e+01\\n      ],\\n      [\\n        -1.219975884631276e+02,\\n        3.729592842981219e+01\\n      ],\\n      [\\n        -1.219975881278515e+02,\\n        3.729592842981219e+01\\n      ],\\n      [\\n        -1.219975881278515e+02,\\n        3.729592826217413e+01\\n      ],\\n      [\\n        -1.219975884631276e+02,\\n        3.729592826217413e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]

        >>> df2 = session.create_dataframe([["9q9j8ue2v71y5zzy0s4q", 6], ["9q9hpvs0d0uy", 5]], schema=["geohash", "precision"])
        >>> df2.select(st_geogfromgeohash(col("geohash"), col("precision")).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.223107910156250e+02,\\n        3.755126953125000e+01\\n      ],\\n      [\\n        -1.223107910156250e+02,\\n        3.755676269531250e+01\\n      ],\\n      [\\n        -1.222998046875000e+02,\\n        3.755676269531250e+01\\n      ],\\n      [\\n        -1.222998046875000e+02,\\n        3.755126953125000e+01\\n      ],\\n      [\\n        -1.223107910156250e+02,\\n        3.755126953125000e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}'), Row(GEOGRAPHY='{\\n  "coordinates": [\\n    [\\n      [\\n        -1.220361328125000e+02,\\n        3.726562500000000e+01\\n      ],\\n      [\\n        -1.220361328125000e+02,\\n        3.730957031250000e+01\\n      ],\\n      [\\n        -1.219921875000000e+02,\\n        3.730957031250000e+01\\n      ],\\n      [\\n        -1.219921875000000e+02,\\n        3.726562500000000e+01\\n      ],\\n      [\\n        -1.220361328125000e+02,\\n        3.726562500000000e+01\\n      ]\\n    ]\\n  ],\\n  "type": "Polygon"\\n}')]
    """
    geohash_col = _to_col_if_str(geohash, "st_geogfromgeohash")

    if precision is None:
        return builtin("st_geogfromgeohash", _emit_ast=_emit_ast)(geohash_col)
    else:
        precision_col = _to_col_if_str(precision, "st_geogfromgeohash")
        return builtin("st_geogfromgeohash", _emit_ast=_emit_ast)(
            geohash_col, precision_col
        )


@publicapi
def st_geogpointfromgeohash(geohash: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Constructs a GEOGRAPHY object that represents a point from a geohash string.

    Args:
        geohash (ColumnOrName): The geohash value to convert to a geography point.

    Returns:
        Column: A GEOGRAPHY object representing a point decoded from the geohash.

    Examples::
        >>> df = session.create_dataframe([["9q9j8ue2v71y5zzy0s4q"], ["9q9hpb8"]], schema=["geohash"])
        >>> df.select(st_geogpointfromgeohash(df["geohash"]).alias("geography_point")).collect()
        [Row(GEOGRAPHY_POINT='{\\n  "coordinates": [\\n    -1.223060999999999e+02,\\n    3.755416200000003e+01\\n  ],\\n  "type": "Point"\\n}'), Row(GEOGRAPHY_POINT='{\\n  "coordinates": [\\n    -1.220024871826172e+02,\\n    3.726905822743459e+01\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(geohash, "st_geogpointfromgeohash")
    return builtin("st_geogpointfromgeohash", _emit_ast=_emit_ast)(c)


@publicapi
def st_geographyfromwkb(
    varchar_or_binary_expression: ColumnOrName,
    allow_invalid: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Parses a WKB (well-known binary) or EWKB (extended well-known binary) input and returns a GEOGRAPHY object.

    Args:
        varchar_or_binary_expression (ColumnOrName): The WKB or EWKB representation as a VARCHAR or BINARY value.
        allow_invalid (ColumnOrName, optional): A boolean column that specifies whether to allow invalid geometries. If True, invalid geometries are accepted; if False or not specified, invalid geometries cause an error.

    Returns:
        Column: A GEOGRAPHY object parsed from the WKB input.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([['01010000006666666666965EC06666666666C64240']], schema=["wkb_data"])
        >>> df.select(st_geographyfromwkb(col("wkb_data")).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -1.223500000000000e+02,\\n    3.755000000000000e+01\\n  ],\\n  "type": "Point"\\n}')]

        >>> df.select(st_geographyfromwkb(col("wkb_data"), lit(True)).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -1.223500000000000e+02,\\n    3.755000000000000e+01\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(varchar_or_binary_expression, "st_geographyfromwkb")
    if allow_invalid is not None:
        allow_invalid_col = _to_col_if_str(allow_invalid, "st_geographyfromwkb")
        return builtin("st_geographyfromwkb", _emit_ast=_emit_ast)(c, allow_invalid_col)
    else:
        return builtin("st_geographyfromwkb", _emit_ast=_emit_ast)(c)


# Aliases
ST_GEOGFROMWKB = st_geographyfromwkb
ST_GEOGRAPHYFROMEWKB = st_geographyfromwkb
ST_GEOGFROMEWKB = st_geographyfromwkb


@publicapi
def st_geographyfromwkt(
    varchar_expression: ColumnOrName,
    allow_invalid: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Parses a WKT (well-known text) or EWKT (extended well-known text) expression and returns a GEOGRAPHY object.

    Args:
        varchar_expression (ColumnOrName): The WKT or EWKT representation of a geography object.
        allow_invalid (ColumnOrName, optional): A boolean expression that specifies whether to allow invalid geometries. If True, invalid geometries are returned as NULL instead of raising an error.

    Returns:
        Column: A GEOGRAPHY object parsed from the input WKT string.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([['POINT(-122.35 37.55)'], ['POINTZ(-122.35 37.55 30)']], schema=["wkt"])
        >>> df.select(st_geographyfromwkt(col("wkt")).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -122.35,\\n    37.55\\n  ],\\n  "type": "Point"\\n}'), Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -122.35,\\n    37.55,\\n    30\\n  ],\\n  "type": "Point"\\n}')]

        >>> df.select(st_geographyfromwkt(col("wkt"), lit(True)).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -122.35,\\n    37.55\\n  ],\\n  "type": "Point"\\n}'), Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -122.35,\\n    37.55,\\n    30\\n  ],\\n  "type": "Point"\\n}')]

    """
    c = _to_col_if_str(varchar_expression, "st_geographyfromwkt")
    if allow_invalid is not None:
        allow_invalid_col = _to_col_if_str(allow_invalid, "st_geographyfromwkt")
        return builtin("st_geographyfromwkt", _emit_ast=_emit_ast)(c, allow_invalid_col)
    else:
        return builtin("st_geographyfromwkt", _emit_ast=_emit_ast)(c)


# aliases
st_geogfromwkt = st_geographyfromwkt
st_geographyfromewkt = st_geographyfromwkt
st_geogfromewkt = st_geographyfromwkt
st_geographyfromtext = st_geographyfromwkt
st_geogfromtext = st_geographyfromwkt


@publicapi
def st_geometryfromwkb(
    varchar_or_binary_expression: ColumnOrName,
    srid: ColumnOrName = None,
    allow_invalid: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Parses a WKB (well-known binary) or EWKB (extended well-known binary) representation of a geometry and returns a GEOMETRY object.

    Args:
        varchar_or_binary_expression (ColumnOrName): A VARCHAR or BINARY expression containing the WKB or EWKB representation of a geometry.
        srid (ColumnOrName, optional): The SRID (spatial reference system identifier) to use for the geometry. If not specified, the SRID from the EWKB is used, or 0 if the input is WKB.
        allow_invalid (ColumnOrName, optional): If TRUE, allows invalid geometries to be processed. If FALSE or not specified, invalid geometries will cause an error.

    Returns:
        Column: A GEOMETRY object parsed from the WKB/EWKB representation.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([
        ...     ['010100000066666666A9CB17411F85EBC19E325641'],
        ...     ['0101000020797F000066666666A9CB17411F85EBC19E325641']
        ... ], schema=["wkb_data"])
        >>> df.select(st_geometryfromwkb(col("wkb_data")).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}'), Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> df2 = session.create_dataframe([
        ...     ['010100000066666666A9CB17411F85EBC19E325641']
        ... ], schema=["wkb_data"])
        >>> df2.select(st_geometryfromwkb(col("wkb_data"), lit(4326)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> df3 = session.create_dataframe([
        ... ['010100000066666666A9CB17411F85EBC19E325641']
        ... ], schema=["wkb_data"])
        >>> df3.select(st_geometryfromwkb(col("wkb_data"), lit(4326), lit(True)).alias("GEOMETRY")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> df3 = session.create_dataframe([
        ... ['010100000066666666A9CB17411F85EBC19E325641']
        ... ], schema=["wkb_data"])
        >>> df3.select(st_geometryfromwkb(col("wkb_data"),allow_invalid=lit(True)).alias("GEOMETRY")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(varchar_or_binary_expression, "st_geometryfromwkb")

    if srid is not None and allow_invalid is not None:
        srid_col = _to_col_if_str(srid, "st_geometryfromwkb")
        allow_invalid_col = _to_col_if_str(allow_invalid, "st_geometryfromwkb")
        return builtin("st_geometryfromwkb", _emit_ast=_emit_ast)(
            c, srid_col, allow_invalid_col
        )
    elif srid is not None:
        srid_col = _to_col_if_str(srid, "st_geometryfromwkb")
        return builtin("st_geometryfromwkb", _emit_ast=_emit_ast)(c, srid_col)
    elif allow_invalid is not None:
        allow_invalid_col = _to_col_if_str(allow_invalid, "st_geometryfromwkb")
        return builtin("st_geometryfromwkb", _emit_ast=_emit_ast)(c, allow_invalid_col)
    else:
        return builtin("st_geometryfromwkb", _emit_ast=_emit_ast)(c)


# aliases
st_geomfromwkb = st_geometryfromwkb
st_geometryfromewkb = st_geometryfromwkb
st_geomfromewkb = st_geometryfromwkb


@publicapi
def st_geometryfromwkt(
    varchar_expression: ColumnOrName,
    srid: ColumnOrName = None,
    allow_invalid: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Parses a WKT (well-known text) input and returns a GEOMETRY object.

    Args:
        varchar_expression (ColumnOrName): A string expression containing the WKT representation of a geometry.
        srid (ColumnOrName, optional): The spatial reference system identifier (SRID) for the geometry.
        allow_invalid (ColumnOrName, optional): Whether to allow invalid geometries.

    Returns:
        Column: A GEOMETRY object parsed from the WKT input

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["POINT(389866.35 5819003.03)"]], schema=["wkt"])
        >>> df.select(st_geometryfromwkt(col("wkt")).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> df.select(st_geometryfromwkt(col("wkt"), lit(4326)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> df.select(st_geometryfromwkt(col("wkt"), lit(4326), lit(True)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]

        >>> df.select(st_geometryfromwkt(col("wkt"), allow_invalid=lit(True)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    3.898663500000000e+05,\\n    5.819003030000000e+06\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(varchar_expression, "st_geometryfromwkt")

    if srid is not None and allow_invalid is not None:
        srid_col = _to_col_if_str(srid, "st_geometryfromwkt")
        allow_invalid_col = _to_col_if_str(allow_invalid, "st_geometryfromwkt")
        return builtin("st_geometryfromwkt", _emit_ast=_emit_ast)(
            c, srid_col, allow_invalid_col
        )
    elif srid is not None:
        srid_col = _to_col_if_str(srid, "st_geometryfromwkt")
        return builtin("st_geometryfromwkt", _emit_ast=_emit_ast)(c, srid_col)
    elif allow_invalid is not None:
        allow_invalid_col = _to_col_if_str(allow_invalid, "st_geometryfromwkt")
        return builtin("st_geometryfromwkt", _emit_ast=_emit_ast)(c, allow_invalid_col)
    else:
        return builtin("st_geometryfromwkt", _emit_ast=_emit_ast)(c)


# aliases
st_geomfromwkt = st_geometryfromwkt
st_geometryfromewkt = st_geometryfromwkt
st_geomfromewkt = st_geometryfromwkt
st_geometryfromtext = st_geometryfromwkt
st_geomfromtext = st_geometryfromwkt


@publicapi
def try_to_geography(
    e: ColumnOrName, allow_invalid: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Parses an input and attempts to produce a GEOGRAPHY value. If the input cannot be parsed as a GEOGRAPHY value, the function returns None instead of reporting an error.

    Args:
        e (ColumnOrName): A GEOGRAPHY object in WKT, WKB, EWKT, EWKB, or GeoJSON format.
        allow_invalid (ColumnOrName, optional): A boolean expression that specifies whether to allow invalid geometries. If True, invalid geometries are allowed and the function attempts to fix them. If False or None, invalid geometries cause the function to return None.

    Returns:
        Column: A GEOGRAPHY object if the input can be parsed successfully, otherwise None.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["POINT(-122.35 37.55)"], ["LINESTRING(-124.20 42.00, -120.01 41.99)"], ["Not a valid input"]], schema=["geog_text"])
        >>> df.select(try_to_geography(col("geog_text")).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    -122.35,\\n    37.55\\n  ],\\n  "type": "Point"\\n}'), Row(GEOGRAPHY='{\\n  "coordinates": [\\n    [\\n      -124.2,\\n      42\\n    ],\\n    [\\n      -120.01,\\n      41.99\\n    ]\\n  ],\\n  "type": "LineString"\\n}'), Row(GEOGRAPHY=None)]

        >>> df = session.create_dataframe([["LINESTRING(100 102,100 102)"]], schema=["geog_text"])
        >>> df.select(try_to_geography(col("geog_text"), lit(True)).alias("geography")).collect()
        [Row(GEOGRAPHY='{\\n  "coordinates": [\\n    [\\n      100,\\n      102\\n    ],\\n    [\\n      100,\\n      102\\n    ]\\n  ],\\n  "type": "LineString"\\n}')]
    """
    c = _to_col_if_str(e, "try_to_geography")
    if allow_invalid is not None:
        allow_invalid_col = _to_col_if_str(allow_invalid, "try_to_geography")
        return builtin("try_to_geography", _emit_ast=_emit_ast)(c, allow_invalid_col)
    else:
        return builtin("try_to_geography", _emit_ast=_emit_ast)(c)


@publicapi
def try_to_geometry(
    input_expr: ColumnOrName,
    srid: ColumnOrName = None,
    allow_invalid: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Attempts to parse a string or binary value as a GEOMETRY object. Returns None if the input cannot be parsed as a valid geometry.

    Args:
        input_expr (ColumnOrName): The GEOMETRY data to parse.
        srid (ColumnOrName, optional): The spatial reference system identifier to assign to the GEOMETRY.
        allow_invalid (ColumnOrName, optional): Whether to allow invalid geometries to be returned.

    Returns:
        Column: A GEOMETRY object if parsing succeeds, None otherwise

    Examples::
        >>> df1 = session.create_dataframe([["POINT(1 2)"]], schema=["geom_str"])
        >>> df1.select(try_to_geometry(df1["geom_str"]).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    1.000000000000000e+00,\\n    2.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]

        >>> df2 = session.create_dataframe([["POINT(1 2)"]], schema=["geom_str"])
        >>> df2.select(try_to_geometry(df2["geom_str"], lit(4326)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    1.000000000000000e+00,\\n    2.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]

        >>> df3 = session.create_dataframe([["INVALID INPUT"]], schema=["geom_str"])
        >>> df3.select(try_to_geometry(df3["geom_str"]).alias("geometry")).collect()
        [Row(GEOMETRY=None)]

        >>> df4 = session.create_dataframe([["POINT(1 2)"]], schema=["geom_str"])
        >>> df4.select(try_to_geometry(df4["geom_str"], lit(4326), lit(True)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    1.000000000000000e+00,\\n    2.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]

        >>> df5 = session.create_dataframe([["POINT(1 2)"]], schema=["geom_str"])
        >>> df5.select(try_to_geometry(df5["geom_str"], allow_invalid=lit(True)).alias("geometry")).collect()
        [Row(GEOMETRY='{\\n  "coordinates": [\\n    1.000000000000000e+00,\\n    2.000000000000000e+00\\n  ],\\n  "type": "Point"\\n}')]
    """
    c = _to_col_if_str(input_expr, "try_to_geometry")

    if srid is not None and allow_invalid is not None:
        srid_col = _to_col_if_str(srid, "try_to_geometry")
        allow_invalid_col = _to_col_if_str(allow_invalid, "try_to_geometry")
        return builtin("try_to_geometry", _emit_ast=_emit_ast)(
            c, srid_col, allow_invalid_col
        )
    elif srid is not None:
        srid_col = _to_col_if_str(srid, "try_to_geometry")
        return builtin("try_to_geometry", _emit_ast=_emit_ast)(c, srid_col)
    elif allow_invalid is not None:
        allow_invalid_col = _to_col_if_str(allow_invalid, "try_to_geometry")
        return builtin("try_to_geometry", _emit_ast=_emit_ast)(c, allow_invalid_col)
    else:
        return builtin("try_to_geometry", _emit_ast=_emit_ast)(c)


@publicapi
def base64_decode_binary(
    input_expr: ColumnOrName,
    alphabet: Optional[ColumnOrName] = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Decodes a base64-encoded string and returns the result as a binary value.

    Args:
        input_expr (ColumnOrName): A base64-encoded string to decode.
        alphabet (ColumnOrName, optional): The base64 alphabet to use for decoding. If not specified, uses the standard base64 alphabet.

    Returns:
        Column: A binary value containing the decoded result.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe(["SEVMUA=="], schema=["input"])
        >>> df.select(base64_decode_binary(col("input")).alias("result")).collect()
        [Row(RESULT=bytearray(b'HELP'))]

        >>> df.select(base64_decode_binary(col('input'), lit('$')).alias('result')).collect()
        [Row(RESULT=bytearray(b'HELP'))]
    """
    from snowflake.snowpark.functions import builtin

    input_col = _to_col_if_str(input_expr, "base64_decode_binary")

    if alphabet is not None:
        alphabet_col = _to_col_if_str(alphabet, "base64_decode_binary")
        return builtin("base64_decode_binary", _emit_ast=_emit_ast)(
            input_col, alphabet_col
        )
    else:
        return builtin("base64_decode_binary", _emit_ast=_emit_ast)(input_col)


@publicapi
def compress(
    input_val: ColumnOrName, method: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Compresses the input string using the specified compression method.

    Args:
        input_val (ColumnOrName): The input string to be compressed.
        method (ColumnOrName): The compression method (e.g., "SNAPPY").

    Returns:
        Column: The compressed binary data.

    Example::
        >>> df = session.create_dataframe([['Snowflake'], ['Hello World']], schema=["input"])
        >>> df.select(compress(df["input"], lit("SNAPPY")).alias("compressed")).collect()
        [Row(COMPRESSED=bytearray(b'\\t Snowflake')), Row(COMPRESSED=bytearray(b'\\x0b(Hello World'))]
    """
    input_col = _to_col_if_str(input_val, "compress")
    method_col = _to_col_if_str(method, "compress")
    return builtin("compress", _emit_ast=_emit_ast)(input_col, method_col)


@publicapi
def decompress_binary(
    input_data: ColumnOrName, method: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Decompresses binary data using the specified compression method.

    Args:
        input_data (ColumnOrName): The binary data to decompress.
        method (ColumnOrName): The compression method used to decompress the data.

    Returns:
        Column: The decompressed binary data.

    Examples::
        >>> from snowflake.snowpark.functions import lit
        >>> from snowflake.snowpark.functions import to_binary, lit
        >>> df = session.create_dataframe([['0920536E6F77666C616B65']], schema=["compressed_hex"])
        >>> df.select(decompress_binary(to_binary(df["compressed_hex"]), lit("SNAPPY")).alias("decompressed")).collect()
        [Row(DECOMPRESSED=bytearray(b'Snowflake'))]
    """
    input_col = _to_col_if_str(input_data, "decompress_binary")
    method_col = _to_col_if_str(method, "decompress_binary")
    return builtin("decompress_binary", _emit_ast=_emit_ast)(input_col, method_col)


@publicapi
def decompress_string(
    input_data: ColumnOrName, method: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Decompresses a BINARY value using the specified compression method and returns the result as a string.

    Args:
        input_data (ColumnOrName): The compressed binary data to decompress.
        method (ColumnOrName): The compression method used. Supported methods include 'SNAPPY', 'GZIP', etc.

    Returns:
        Column: The decompressed string.

    Example::

        >>> from snowflake.snowpark.functions import to_binary
        >>> df = session.create_dataframe([['0920536E6F77666C616B65', 'SNAPPY']], schema=["compressed_hex", "method"])
        >>> df.select(decompress_string(to_binary(df["compressed_hex"], 'HEX'), df["method"]).alias("decompressed")).collect()
        [Row(DECOMPRESSED='Snowflake')]
    """
    input_col = _to_col_if_str(input_data, "decompress_string")
    method_col = _to_col_if_str(method, "decompress_string")
    return builtin("decompress_string", _emit_ast=_emit_ast)(input_col, method_col)


@publicapi
def md5_binary(msg: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the MD5 hash of the input message as a binary value.

    Args:
        msg (ColumnOrName): The input message to compute the MD5 hash for.

    Returns:
        Column: The MD5 hash as a binary value (bytearray).

    Examples::
        >>> from snowflake.snowpark import Row
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["Snowflake"], ["test"], [""]], schema=["msg"])
        >>> result = df.select(md5_binary(col("msg")).alias("md5_result")).collect()

        >>> expected = [
        ... Row(MD5_RESULT=bytearray(b'\\xed\\xf1C\\x90u\\xa8:D\\x7f\\xb8\\xb60\\xdd\\xc9\\xc8\\xde')),  # "Snowflake"
        ... Row(MD5_RESULT=bytearray(b"\\t\\x8fk\\xcdF!\\xd3s\\xca\\xdeN\\x83&'\\xb4\\xf6")),           # "test"
        ... Row(MD5_RESULT=bytearray(b'\\xd4\\x1d\\x8c\\xd9\\x8f\\x00\\xb2\\x04\\xe9\\x80\\t\\x98\\xec\\xf8B~'))  # "" (empty)
        ... ]

        >>> assert result == expected
    """
    c = _to_col_if_str(msg, "md5_binary")
    return builtin("md5_binary", _emit_ast=_emit_ast)(c)


@publicapi
def md5_number_lower64(msg: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns a 64-bit number from the lower 64 bits of the MD5 hash of the input message.

    Args:
        msg (ColumnOrName): The input message to hash.

    Returns:
        Column: A 64-bit number representing the lower 64 bits of the MD5 hash.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["Snowflake"], ["test"], ["hello"]], schema=["msg"])
        >>> df.select(md5_number_lower64(col("msg")).alias("result")).collect()
        [Row(RESULT=9203306159527282910), Row(RESULT=14618207765679027446), Row(RESULT=13362634815750784402)]
    """
    c = _to_col_if_str(msg, "md5_number_lower64")
    return builtin("md5_number_lower64", _emit_ast=_emit_ast)(c)


@publicapi
def md5_number_upper64(msg: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the upper 64 bits of the MD5 hash of the input message as a number.

    Args:
        msg (ColumnOrName): The input message to hash.

    Returns:
        Column: A column containing the upper 64 bits of the MD5 hash as a number.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["Snowflake"], ["test"], ["hello"]], schema=["msg"])
        >>> df.select(md5_number_upper64(col("msg")).alias("result")).collect()
        [Row(RESULT=17145559544104499780), Row(RESULT=688887797400064883), Row(RESULT=6719722671305337462)]
    """
    c = _to_col_if_str(msg, "md5_number_upper64")
    return builtin("md5_number_upper64", _emit_ast=_emit_ast)(c)


@publicapi
def sha1_binary(msg: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the SHA-1 hash of the input message as a binary value.

    Args:
        msg (ColumnOrName): The input message to hash.

    Returns:
        Column: The SHA-1 hash as a binary value.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["Snowflake"], ["test"], ["hello"]], schema=["msg"])
        >>> df.select(sha1_binary(col("msg")).alias("sha1_result")).collect()
        [Row(SHA1_RESULT=bytearray(b'\\xfd\\xa7k\\x0b\\xcc\\x1e\\x87\\xcf%\\x9b\\x1d\\x1e2q\\xd7oY\\x0f\\xb5\\xdd')), Row(SHA1_RESULT=bytearray(b'\\xa9J\\x8f\\xe5\\xcc\\xb1\\x9b\\xa6\\x1cL\\x08s\\xd3\\x91\\xe9\\x87\\x98/\\xbb\\xd3')), Row(SHA1_RESULT=bytearray(b'\\xaa\\xf4\\xc6\\x1d\\xdc\\xc5\\xe8\\xa2\\xda\\xbe\\xde\\x0f;H,\\xd9\\xae\\xa9CM'))]
    """
    c = _to_col_if_str(msg, "sha1_binary")
    return builtin("sha1_binary", _emit_ast=_emit_ast)(c)


@publicapi
def sha2_binary(
    msg: ColumnOrName, digest_size: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Returns a binary SHA-2 hash of the input message. The digest size determines the hash algorithm used.

    Args:
        msg (ColumnOrName): The input message to hash.
        digest_size (ColumnOrName, optional): The digest size in bits. Valid values are 224, 256, 384, and 512. Defaults to 256 if not specified.

    Returns:
        Column: A binary representation of the SHA-2 hash.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["Snowflake"], ["test"], ["hello"]], schema=["msg"])
        >>> df.select(sha2_binary(col("msg")).alias("result")).collect()
        [Row(RESULT=bytearray(b'\\x1d\\xbdY\\xf6a\\xd6\\x8b\\x90rO!\\x08C\\x96\\xb8eIqs\\xe4\\xd2qOM\\x91\\xcf\\x05\\xfa_\\xc5\\xe1\\x8d')), Row(RESULT=bytearray(b'\\x9f\\x86\\xd0\\x81\\x88L}e\\x9a/\\xea\\xa0\\xc5Z\\xd0\\x15\\xa3\\xbfO\\x1b+\\x0b\\x82,\\xd1]l\\x15\\xb0\\xf0\\n\\x08')), Row(RESULT=bytearray(b',\\xf2M\\xba_\\xb0\\xa3\\x0e&\\xe8;*\\xc5\\xb9\\xe2\\x9e\\x1b\\x16\\x1e\\\\\\x1f\\xa7B^s\\x043b\\x93\\x8b\\x98$'))]
        >>> df.select(sha2_binary(col("msg"), lit(224)).alias("result")).collect()
        [Row(RESULT=bytearray(b'bg\\xd3\\xd7\\xa5\\x99)\\xe6\\x86M\\xd4\\xb77\\xd9\\x8e>\\xf8V\\x9d\\x9f\\x88\\xa7FfG\\x83\\x852')), Row(RESULT=bytearray(b'\\x90\\xa3\\xed\\x9e2\\xb2\\xaa\\xf4\\xc6\\x1cA\\x0e\\xb9%Ba\\x19\\xe1\\xa9\\xdcS\\xd4(j\\xde\\x99\\xa8\\t')), Row(RESULT=bytearray(b'\\xea\\t\\xae\\x9c\\xc6v\\x8cP\\xfc\\xee\\x90>\\xd0TUn[\\xfc\\x83G\\x90\\x7f\\x12Y\\x8a\\xa2A\\x93'))]
    """
    c = _to_col_if_str(msg, "sha2_binary")
    if digest_size is None:
        return builtin("sha2_binary", _emit_ast=_emit_ast)(c)
    else:
        d = _to_col_if_str(digest_size, "sha2_binary")
        return builtin("sha2_binary", _emit_ast=_emit_ast)(c, d)


@publicapi
def soundex_p123(varchar_expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns a phonetic representation of a string using the Soundex algorithm with P123 encoding.
    This function converts names or words that sound similar into the same code, making it useful
    for fuzzy matching and searching.

    Args:
        varchar_expr (ColumnOrName): The string expression to convert to Soundex P123 format.

    Returns:
        Column: The Soundex P123 encoded string.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["Pfister"], ["Lloyd"], ["Smith"], ["Johnson"]], schema=["name"])
        >>> df.select(soundex_p123(col("name")).alias("soundex_result")).collect()
        [Row(SOUNDEX_RESULT='P123'), Row(SOUNDEX_RESULT='L430'), Row(SOUNDEX_RESULT='S530'), Row(SOUNDEX_RESULT='J525')]
    """
    c = _to_col_if_str(varchar_expr, "soundex_p123")
    return builtin("soundex_p123", _emit_ast=_emit_ast)(c)


@publicapi
def strtok(
    string: ColumnOrName,
    delimiter: ColumnOrName = None,
    part_nr: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Tokenizes a string with the given set of delimiters and returns the requested part.

    Args:
        string (ColumnOrName): The string to be tokenized.
        delimiter (ColumnOrName, optional): A set of delimiters. Each character in the delimiter string is treated as a delimiter. If not specified, defaults to a single space character.
        part_nr (ColumnOrName, optional): The requested part number (1-based). If not specified, returns the entire string.

    Returns:
        Column: The requested part of the tokenized string.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["a.b.c"]], schema=["string_col"])
        >>> df.select(strtok(col("string_col")).alias("result")).collect()
        [Row(RESULT='a.b.c')]
        >>> df.select(strtok(col("string_col"), lit(".")).alias("result")).collect()
        [Row(RESULT='a')]
        >>> df.select(strtok(col("string_col"), lit("."), lit(2)).alias("result")).collect()
        [Row(RESULT='b')]
        >>> df2 = session.create_dataframe([["user@snowflake.com"]], schema=["string_col"])
        >>> df2.select(strtok(col("string_col"), lit("@."), lit(1)).alias("result")).collect()
        [Row(RESULT='user')]
        >>> df2.select(strtok(col("string_col"), lit("@."), lit(3)).alias("result")).collect()
        [Row(RESULT='com')]
    """
    string_col = _to_col_if_str(string, "strtok")

    if delimiter is None and part_nr is None:
        return builtin("strtok", _emit_ast=_emit_ast)(string_col)
    elif delimiter is not None and part_nr is None:
        delimiter_col = _to_col_if_str(delimiter, "strtok")
        return builtin("strtok", _emit_ast=_emit_ast)(string_col, delimiter_col)
    else:
        delimiter_col = (
            _to_col_if_str(delimiter, "strtok") if delimiter is not None else lit(" ")
        )
        part_nr_col = _to_col_if_str(part_nr, "strtok")
        return builtin("strtok", _emit_ast=_emit_ast)(
            string_col, delimiter_col, part_nr_col
        )


@publicapi
def try_base64_decode_binary(
    input_expr: ColumnOrName, alphabet: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Decodes a base64-encoded string to binary data. Returns None if the input is not valid base64.

    Args:
        input_expr (ColumnOrName): The base64-encoded string to decode.
        alphabet (ColumnOrName, optional): The base64 alphabet to use for decoding. If not specified, uses the standard base64 alphabet.

    Returns:
        Column: A column containing the decoded binary data, or None if the input is invalid.

    Examples::
        >>> from snowflake.snowpark.functions import base64_encode
        >>> df = session.create_dataframe(["HELP", "TEST"], schema=["input"])
        >>> df.select(try_base64_decode_binary(base64_encode(df["input"])).alias("result")).collect()
        [Row(RESULT=bytearray(b'HELP')), Row(RESULT=bytearray(b'TEST'))]

        >>> df2 = session.create_dataframe(["SEVMUA==", "VEVTVA=="], schema=["encoded"])
        >>> df2.select(try_base64_decode_binary(df2["encoded"]).alias("result")).collect()
        [Row(RESULT=bytearray(b'HELP')), Row(RESULT=bytearray(b'TEST'))]

        >>> df3 = session.create_dataframe(["invalid_base64!"], schema=["bad_input"])
        >>> df3.select(try_base64_decode_binary(df3["bad_input"]).alias("result")).collect()
        [Row(RESULT=None)]

        >>> df4 = session.create_dataframe(["SEVMUA=="], schema=["encoded"])
        >>> df4.select(try_base64_decode_binary(df4["encoded"], lit("$")).alias("result")).collect()
        [Row(RESULT=bytearray(b'HELP'))]
    """
    input_col = _to_col_if_str(input_expr, "try_base64_decode_binary")

    if alphabet is not None:
        alphabet_col = _to_col_if_str(alphabet, "try_base64_decode_binary")
        return builtin("try_base64_decode_binary", _emit_ast=_emit_ast)(
            input_col, alphabet_col
        )
    else:
        return builtin("try_base64_decode_binary", _emit_ast=_emit_ast)(input_col)


@publicapi
def try_base64_decode_string(
    input_expr: ColumnOrName, alphabet: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Decodes a base64-encoded string and returns the result. If the input is not a valid base64-encoded string, returns NULL instead of raising an error.

    Args:
        input_expr (ColumnOrName): A base64-encoded string to decode.
        alphabet (ColumnOrName, optional): The base64 alphabet to use for decoding. If not specified, uses the standard base64 alphabet.

    Returns:
        Column: The decoded string, or NULL if the input is not valid base64.

    Examples::
        >>> df = session.create_dataframe([["SEVMTE8="]], schema=["encoded"])
        >>> df.select(try_base64_decode_string(df["encoded"]).alias('result')).collect()
        [Row(RESULT='HELLO')]

        >>> df = session.create_dataframe([["invalid_base64"]], schema=["encoded"])
        >>> df.select(try_base64_decode_string(df["encoded"]).alias('result')).collect()
        [Row(RESULT=None)]

        >>> df = session.create_dataframe([["SEVMTE8="]], schema=["encoded"])
        >>> df.select(try_base64_decode_string(df["encoded"], lit('$')).alias('result')).collect()
        [Row(RESULT='HELLO')]
    """
    c = _to_col_if_str(input_expr, "try_base64_decode_string")
    if alphabet is not None:
        alphabet_col = _to_col_if_str(alphabet, "try_base64_decode_string")
        return builtin("try_base64_decode_string", _emit_ast=_emit_ast)(c, alphabet_col)
    else:
        return builtin("try_base64_decode_string", _emit_ast=_emit_ast)(c)


@publicapi
def try_hex_decode_binary(input_expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Decodes a hex-encoded string to binary data. Returns None if the input is not a valid hex string.

    Args:
        input_expr (ColumnOrName): A hex-encoded string to decode to binary data.

    Returns:
        Column: The decoded binary data as bytearray, or None if input is invalid.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["41426162"], ["48656C6C6F"], ["576F726C64"]], schema=["hex_string"])
        >>> df.select(try_hex_decode_binary(col("hex_string")).alias("decoded_binary")).collect()
        [Row(DECODED_BINARY=bytearray(b'ABab')), Row(DECODED_BINARY=bytearray(b'Hello')), Row(DECODED_BINARY=bytearray(b'World'))]
    """
    c = _to_col_if_str(input_expr, "try_hex_decode_binary")
    return builtin("try_hex_decode_binary", _emit_ast=_emit_ast)(c)


@publicapi
def try_hex_decode_string(input_expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Decodes a hex-encoded string to its original string value. Returns None if the input is not a valid hex string.

    Args:
        input_expr (ColumnOrName): The hex-encoded string to decode.

    Returns:
        Column: The decoded string, or None if the input is not valid hex.

    Examples::
        >>> df = session.create_dataframe([["41614262"], ["127"], ["invalid_hex"]], schema=["hex_input"])
        >>> df.select(try_hex_decode_string(df["hex_input"]).alias("decoded")).collect()
        [Row(DECODED='AaBb'), Row(DECODED=None), Row(DECODED=None)]
    """
    c = _to_col_if_str(input_expr, "try_hex_decode_string")
    return builtin("try_hex_decode_string", _emit_ast=_emit_ast)(c)


@publicapi
def unicode(input_str: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the Unicode code point of the first character in a string.

    Args:
        input_str (ColumnOrName): The input string column or string value to get the Unicode code point from.

    Returns:
        Column: The Unicode code point of the first character. Returns 0 for empty strings.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([['a'], ['❄'], ['cde'], ['']], schema=["input_str"])
        >>> df.select(unicode(col("input_str")).alias("unicode_result")).collect()
        [Row(UNICODE_RESULT=97), Row(UNICODE_RESULT=10052), Row(UNICODE_RESULT=99), Row(UNICODE_RESULT=0)]
    """
    c = _to_col_if_str(input_str, "unicode")
    return builtin("unicode", _emit_ast=_emit_ast)(c)


@publicapi
def uuid_string(
    uuid: ColumnOrName = None, name: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Returns a universally unique identifier (UUID) as a string. If the uuid is provided, also the name must be provided.

    Args:
        uuid (ColumnOrName, optional): The namespace UUID as a string. If provided, generates a UUID based on this namespace.
        name (ColumnOrName, optional): The name to use for UUID generation. Used in combination with uuid parameter.

    Returns:
        Column: The UUID string.

    Examples::
        >>> from snowflake.snowpark.functions import col

        >>> df = session.create_dataframe(
        ...     [["fe971b24-9572-4005-b22f-351e9c09274d", "foo"]], schema=["uuid", "name"]
        ... )

        >>> df.select(uuid_string().alias("random_uuid")).collect()
        [Row(RANDOM_UUID='...')]

        >>> result = df.select(
        ...     uuid_string(col("uuid"), col("name")).alias("NAMED_UUID")
        ... ).collect()
        >>> expected_uuid = "dc0b6f65-fca6-5b4b-9d37-ccc3fde1f3e2"
        >>> result[0]["NAMED_UUID"] == expected_uuid
        True
    """
    if uuid is None and name is None:
        return builtin("uuid_string", _emit_ast=_emit_ast)()
    else:
        uuid_col = _to_col_if_str(uuid, "uuid_string")
        name_col = _to_col_if_str(name, "uuid_string")
        return builtin("uuid_string", _emit_ast=_emit_ast)(uuid_col, name_col)


@publicapi
def booland_agg(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns True if all input values are True (or equivalent to True). Returns False if any input value is False (or equivalent to False). None values are ignored unless all values are None, in which case None is returned.

    Args:
        expr (ColumnOrName): The boolean values to aggregate.

    Returns:
        Column: True if all values are True, False if any value is False, or None if all values are None.

    Examples::
        >>> df = session.create_dataframe([True, True, True], schema=["a"])
        >>> df.select(booland_agg("a")).collect()
        [Row(BOOLAND_AGG("A")=True)]
        >>> df = session.create_dataframe([True, False, True], schema=["a"])
        >>> df.select(booland_agg("a")).collect()
        [Row(BOOLAND_AGG("A")=False)]
        >>> df = session.create_dataframe([1, 2, 3], schema=["a"])
        >>> df.select(booland_agg("a")).collect()
        [Row(BOOLAND_AGG("A")=True)]
        >>> df = session.create_dataframe([1, 0, 2], schema=["a"])
        >>> df.select(booland_agg("a")).collect()
        [Row(BOOLAND_AGG("A")=False)]
    """
    c = _to_col_if_str(expr, "booland_agg")
    return builtin("booland_agg", _emit_ast=_emit_ast)(c)


@publicapi
def boolxor_agg(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the logical XOR of all non-None records in a group. If all records inside a group are None, returns None.

    Args:
        expr (ColumnOrName): The boolean values to aggregate.

    Returns:
        Column: The logical XOR result of all non-None boolean values in the group.

    Examples::

        >>> df = session.create_dataframe([
        ...     [True],
        ...     [False],
        ...     [False],
        ...     [False]
        ... ], schema=["col1"])
        >>> df.select(boolxor_agg(df["col1"])).collect()
        [Row(BOOLXOR_AGG("COL1")=True)]

        >>> df = session.create_dataframe([
        ...     [True],
        ...     [True],
        ...     [False],
        ...     [False]
        ... ], schema=["col1"])
        >>> df.select(boolxor_agg(df["col1"])).collect()
        [Row(BOOLXOR_AGG("COL1")=False)]

        >>> df = session.create_dataframe([
        ...     [False],
        ...     [False],
        ...     [False],
        ...     [False]
        ... ], schema=["col1"])
        >>> df.select(boolxor_agg(df["col1"])).collect()
        [Row(BOOLXOR_AGG("COL1")=False)]
    """
    c = _to_col_if_str(expr, "boolxor_agg")
    return builtin("boolxor_agg", _emit_ast=_emit_ast)(c)


@publicapi
def regr_valy(y: ColumnOrName, x: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the y value for each row where x is not None. If x is None, returns None.
    This function is used in linear regression calculations to get the dependent variable values
    for valid data points.

    Args:
        y (ColumnOrName): The dependent variable column or column name.
        x (ColumnOrName): The independent variable column or column name.

    Returns:
        Column: A column containing the y values where x is not None, None otherwise.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([(2.0, 1.0), (None, 3.0), (6.0, None)], schema=["col_y", "col_x"])
        >>> df.select(regr_valy(col("col_y"), col("col_x")).alias("result")).collect()
        [Row(RESULT=2.0), Row(RESULT=None), Row(RESULT=None)]
    """
    y_col = _to_col_if_str(y, "regr_valy")
    x_col = _to_col_if_str(x, "regr_valy")
    return builtin("regr_valy", _emit_ast=_emit_ast)(y_col, x_col)


@publicapi
def zeroifnull(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns zero if the input expression is None; otherwise, returns the input expression.

    Args:
        expr (ColumnOrName): The input expression to evaluate for None values.

    Returns:
        Column: Zero if the input expression is None, otherwise the original value.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[1], [None], [5], [0]], schema=["a"])
        >>> df.select(zeroifnull(col("a")).alias("result")).collect()
        [Row(RESULT=1), Row(RESULT=0), Row(RESULT=5), Row(RESULT=0)]
    """
    c = _to_col_if_str(expr, "zeroifnull")
    return builtin("zeroifnull", _emit_ast=_emit_ast)(c)


@publicapi
def cot(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Computes the cotangent of the input column. The input should be expressed in radians.

    Args:
        expr (ColumnOrName): The input column or column name containing values in radians.

    Returns:
        Column: A column containing the cotangent values.

    Examples::
        >>> from snowflake.snowpark.types import DecimalType
        >>> df = session.create_dataframe([[1.0471975512], [0.7853981634], [1.5707963268]], schema=["a"])
        >>> df.select(cot(df["a"]).cast(DecimalType(scale=10)).alias("cot_result")).collect()
        [Row(COT_RESULT=Decimal('0.5773502692')), Row(COT_RESULT=Decimal('1.0000000000')), Row(COT_RESULT=Decimal('0E-10'))]
    """
    c = _to_col_if_str(expr, "cot")
    return builtin("cot", _emit_ast=_emit_ast)(c)


@publicapi
def mod(expr1: ColumnOrName, expr2: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the remainder of expr1 divided by expr2.

    Args:
        expr1 (ColumnOrName): The dividend column or column name.
        expr2 (ColumnOrName): The divisor column or column name.

    Returns:
        Column: The remainder of expr1 divided by expr2.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[10, 3], [15, 4], [7, 2]], schema=["a", "b"])
        >>> df.select(mod(col("a"), col("b")).alias("mod_result")).collect()
        [Row(MOD_RESULT=1), Row(MOD_RESULT=3), Row(MOD_RESULT=1)]
    """
    c1 = _to_col_if_str(expr1, "mod")
    c2 = _to_col_if_str(expr2, "mod")
    return builtin("mod", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def pi(_emit_ast: bool = True) -> Column:
    """
    Returns the mathematical constant pi (approximately 3.141592654).

    Returns:
        Column: The value of pi.

    Examples::
        >>> df = session.create_dataframe([[1]], schema=["dummy"])
        >>> df.select(pi().alias("pi_value")).collect()
        [Row(PI_VALUE=3.141592653589793)]
    """
    from snowflake.snowpark.functions import builtin

    return builtin("pi", _emit_ast=_emit_ast)()


@publicapi
def square(expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the square of a numeric expression (expr * expr).

    Args:
        expr (ColumnOrName): The numeric values to be squared.

    Returns:
        Column: The square of the input values.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[-2.0], [3.15]], schema=["a"])
        >>> df.select(square(col("a")).alias("square")).collect()
        [Row(SQUARE=4.0), Row(SQUARE=9.9225)]
        >>> df = session.create_dataframe([[4], [5]], schema=["a"])
        >>> df.select(square(col("a"), _emit_ast=False).alias("square")).collect()
        [Row(SQUARE=16.0), Row(SQUARE=25.0)]
    """
    c = _to_col_if_str(expr, "square")
    return builtin("square", _emit_ast=_emit_ast)(c)


@publicapi
def width_bucket(
    expr: ColumnOrName,
    min_value: ColumnOrName,
    max_value: ColumnOrName,
    num_buckets: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Constructs equi-width histograms, in which the histogram range is divided
    into intervals that have identical sizes, returning the bucket number that
    the input expression would be assigned to.

    Args:
        expr (ColumnOrName): The expression to evaluate and assign to a bucket.
        min_value (ColumnOrName): The minimum value of the histogram range.
        max_value (ColumnOrName): The maximum value of the histogram range.
        num_buckets (ColumnOrName): The number of buckets to create.

    Returns:
        Column: The bucket number (1-based) that the input expression falls into.

    Examples::
        >>> df = session.create_dataframe([
        ...     [290000.00],
        ...     [320000.00],
        ...     [399999.99],
        ...     [400000.00],
        ...     [470000.00],
        ...     [510000.00]
        ... ], schema=["price"])
        >>> df.select(width_bucket(df["price"], lit(200000), lit(600000), lit(4)).alias("sales_group")).collect()
        [Row(SALES_GROUP=1), Row(SALES_GROUP=2), Row(SALES_GROUP=2), Row(SALES_GROUP=3), Row(SALES_GROUP=3), Row(SALES_GROUP=4)]
        >>> df = session.create_dataframe([[150000.00]], schema=["price"])
        >>> df.select(width_bucket(df["price"], lit(200000), lit(600000), lit(4)).alias("sales_group")).collect()
        [Row(SALES_GROUP=0)]
        >>> df = session.create_dataframe([[700000.00]], schema=["price"])
        >>> df.select(width_bucket(df["price"], lit(200000), lit(9600000), lit(4)).alias("sales_group")).collect()
        [Row(SALES_GROUP=1)]
    """
    expr_col = _to_col_if_str(expr, "width_bucket")
    min_val_col = _to_col_if_str(min_value, "width_bucket")
    max_val_col = _to_col_if_str(max_value, "width_bucket")
    num_buckets_col = _to_col_if_str(num_buckets, "width_bucket")

    return builtin("width_bucket", _emit_ast=_emit_ast)(
        expr_col, min_val_col, max_val_col, num_buckets_col
    )


@publicapi
def hex_decode_string(input_expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Decodes a hexadecimal-encoded string into its original string representation.

    Args:
        input_expr (ColumnOrName): The column or string containing the hexadecimal-encoded string to decode.

    Returns:
        Column: The decoded string.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([["536E6F77666C616B65"], ["48454C4C4F"]], schema=["hex_string"])
        >>> df.select(hex_decode_string(col("hex_string")).alias("decoded")).collect()
        [Row(DECODED='Snowflake'), Row(DECODED='HELLO')]
    """
    c = _to_col_if_str(input_expr, "hex_decode_string")
    return builtin("hex_decode_string", _emit_ast=_emit_ast)(c)


@publicapi
def jarowinkler_similarity(
    string_expr1: ColumnOrName, string_expr2: ColumnOrName, _emit_ast: bool = True
) -> Column:
    """
    Computes the Jaro-Winkler similarity between two strings. The Jaro-Winkler similarity
    is a string metric measuring an edit distance between two sequences. It is a variant
    of the Jaro distance metric designed to give more favorable ratings to strings with
    common prefixes.

    Args:
        string_expr1 (ColumnOrName): The first string expression to compare.
        string_expr2 (ColumnOrName): The second string expression to compare.

    Returns:
        Column: The Jaro-Winkler similarity score as an integer between 0 and 100.

    Examples::
        >>> df = session.create_dataframe([
        ...     ("Snowflake", "Oracle"),
        ...     ("Ich weiß nicht", "Ich wei? nicht"),
        ...     ("Gute nacht", "Ich weis nicht"),
        ...     ("święta", "swieta"),
        ...     ("", ""),
        ...     ("test", "test")
        ... ], schema=["s", "t"])
        >>> df.select(jarowinkler_similarity(df["s"], df["t"]).alias("similarity")).collect()
        [Row(SIMILARITY=61), Row(SIMILARITY=97), Row(SIMILARITY=56), Row(SIMILARITY=77), Row(SIMILARITY=0), Row(SIMILARITY=100)]
    """
    c1 = _to_col_if_str(string_expr1, "jarowinkler_similarity")
    c2 = _to_col_if_str(string_expr2, "jarowinkler_similarity")
    return builtin("jarowinkler_similarity", _emit_ast=_emit_ast)(c1, c2)


@publicapi
def parse_url(
    string_expr: ColumnOrName, permissive: ColumnOrName = None, _emit_ast: bool = True
) -> Column:
    """
    Parses a URL string and returns a JSON object containing the URL components.

    Args:
        string_expr (ColumnOrName): The URL string to parse.
        permissive (ColumnOrName, optional): If 1, parsing errors are ignored and None is returned. If 0 or omitted, parsing errors raise an exception.

    Returns:
        Column: A JSON object containing the parsed URL components.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([
        ...     ['https://www.snowflake.com/'],
        ...     ['http://USER:PASS@EXAMPLE.INT:4345/HELLO.PHP?USER=1'],
        ...     ['mailto:abc@xyz.com'],
        ...     [None]
        ... ], schema=["url"])
        >>> df.select(parse_url(col("url"))).collect()
        [Row(PARSE_URL("URL")='{\\n  "fragment": null,\\n  "host": "www.snowflake.com",\\n  "parameters": null,\\n  "path": "",\\n  "port": null,\\n  "query": null,\\n  "scheme": "https"\\n}'), Row(PARSE_URL("URL")='{\\n  "fragment": null,\\n  "host": "USER:PASS@EXAMPLE.INT",\\n  "parameters": {\\n    "USER": "1"\\n  },\\n  "path": "HELLO.PHP",\\n  "port": "4345",\\n  "query": "USER=1",\\n  "scheme": "http"\\n}'), Row(PARSE_URL("URL")='{\\n  "fragment": null,\\n  "host": null,\\n  "parameters": null,\\n  "path": "abc@xyz.com",\\n  "port": null,\\n  "query": null,\\n  "scheme": "mailto"\\n}'), Row(PARSE_URL("URL")=None)]

        >>> df2 = session.create_dataframe([
        ...     ['example.int/hello.php?user=12#nofragment']
        ... ], schema=["invalid_url"])
        >>> df2.select(parse_url(col("invalid_url"), lit(1))).collect()
        [Row(PARSE_URL("INVALID_URL", 1)='{\\n  "error": "scheme not specified"\\n}')]
    """
    c = _to_col_if_str(string_expr, "parse_url")
    if permissive is not None:
        p = _to_col_if_str(permissive, "parse_url")
        return builtin("parse_url", _emit_ast=_emit_ast)(c, p)
    else:
        return builtin("parse_url", _emit_ast=_emit_ast)(c)


@publicapi
def regexp_instr(
    subject: ColumnOrName,
    pattern: ColumnOrName,
    position: ColumnOrName = None,
    occurrence: ColumnOrName = None,
    option: ColumnOrName = None,
    regexp_parameters: ColumnOrName = None,
    group_num: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the position of the specified occurrence of the regular expression pattern in the string subject. If no match is found, returns 0.

    Args:
        subject (ColumnOrName): The string to search in.
        pattern (ColumnOrName): The regular expression pattern to search for.
        position (ColumnOrName, optional): The position in the string to start the search. Default is 1.
        occurrence (ColumnOrName, optional): The occurrence of the pattern to find. Default is 1.
        option (ColumnOrName, optional): Specifies whether to return the position of the first character of the match (0) or the position of the first character following the match (1). Default is 0.
        regexp_parameters (ColumnOrName, optional): String of one or more characters that specifies the parameters for the regular expression. Default is 'c' (case-sensitive).
        Supported values:
            - `c`: Case-sensitive matching
            - `i`: Case-insensitive matching
            - `m`: Multi-line mode
            - `e`: Extract submatches
            - `s`: Single-line mode (POSIX wildcard character `.` matches `\\n`)
        group_num (ColumnOrName, optional): Specifies which capture group to return the position for. Default is None, which returns the position of the entire match.

    Returns:
        Column: The position of the match, or 0 if no match is found

    Examples::
        # Basic usage - only subject and pattern
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["nevermore1, nevermore2, nevermore3.", "nevermore\\d"]], schema=["subject", "pattern"])
        >>> df.select(regexp_instr(col("subject"), col("pattern")).alias("basic_match")).collect()
        [Row(BASIC_MATCH=1)]

        # With position parameter
        >>> df2 = session.create_dataframe([["Hello world", "world", 7]], schema=["subject", "pattern", "position"])
        >>> df2.select(regexp_instr(col("subject"), col("pattern"), col("position")).alias("position_match")).collect()
        [Row(POSITION_MATCH=7)]

        # With position and occurrence parameters
        >>> df3 = session.create_dataframe([["nevermore1, nevermore2, nevermore3.", "nevermore\\d", 1, 2]], schema=["subject", "pattern", "position", "occurrence"])
        >>> df3.select(regexp_instr(col("subject"), col("pattern"), col("position"), col("occurrence")).alias("second_occurrence")).collect()
        [Row(SECOND_OCCURRENCE=13)]

        # With position, occurrence, and option parameters
        >>> df4 = session.create_dataframe([["Hello world", "world", 1, 1, 1]], schema=["subject", "pattern", "position", "occurrence", "option"])
        >>> df4.select(regexp_instr(col("subject"), col("pattern"), col("position"), col("occurrence"), col("option")).alias("after_match")).collect()
        [Row(AFTER_MATCH=12)]

        # With position, occurrence, option, and regexp_parameters
        >>> df5 = session.create_dataframe([["Hello world", "hello", 1, 1, 0, "i"]], schema=["subject", "pattern", "position", "occurrence", "option", "regexp_parameters"])
        >>> df5.select(regexp_instr(col("subject"), col("pattern"), col("position"), col("occurrence"), col("option"), col("regexp_parameters")).alias("case_insensitive")).collect()
        [Row(CASE_INSENSITIVE=1)]

        # With all parameters including group_num
        >>> df6 = session.create_dataframe([["Hello (World) (Test)", "(\\w+)", 1, 1, 0, "c", 1]], schema=["subject", "pattern", "position", "occurrence", "option", "regexp_parameters", "group_num"])
        >>> df6.select(regexp_instr(col("subject"), col("pattern"), col("position"), col("occurrence"), col("option"), col("regexp_parameters"), col("group_num")).alias("first_group")).collect()
        [Row(FIRST_GROUP=1)]

        # Skipping position - with occurrence only
        >>> df7 = session.create_dataframe([["nevermore1, nevermore2, nevermore3.", "nevermore\\d", "2"]], schema=["subject", "pattern", "occurrence"])
        >>> df7.select(regexp_instr(col("subject"), col("pattern"), occurrence=col("occurrence")).alias("skip_position")).collect()
        [Row(SKIP_POSITION=13)]

        # Skipping position and occurrence - with option only
        >>> df8 = session.create_dataframe([["Hello world", "world", 1]], schema=["subject", "pattern", "option"])
        >>> df8.select(regexp_instr(col("subject"), col("pattern"), option=col("option")).alias("skip_position_occurrence")).collect()
        [Row(SKIP_POSITION_OCCURRENCE=12)]

        # Skipping position, occurrence, and option - with regexp_parameters only
        >>> df9 = session.create_dataframe([["Hello World", "hello", "i"]], schema=["subject", "pattern", "regexp_parameters"])
        >>> df9.select(regexp_instr(col("subject"), col("pattern"), regexp_parameters=col("regexp_parameters")).alias("skip_to_regexp_params")).collect()
        [Row(SKIP_TO_REGEXP_PARAMS=1)]

        # Skipping position, occurrence, option, and regexp_parameters - with group_num only
        >>> df10 = session.create_dataframe([["Hello (world) (Test)", "(\\w+)", 1]], schema=["subject", "pattern", "group_num"])
        >>> df10.select(regexp_instr(col("subject"), col("pattern"), group_num=col("group_num")).alias("skip_to_group_num")).collect()
        [Row(SKIP_TO_GROUP_NUM=1)]

        # Skipping position and occurrence - with option and regexp_parameters
        >>> df11 = session.create_dataframe([["Hello World", "Hello", 1, "i"]], schema=["subject", "pattern", "option", "regexp_parameters"])
        >>> df11.select(regexp_instr(col("subject"), col("pattern"), option=col("option"), regexp_parameters=col("regexp_parameters")).alias("skip_position_occurrence_with_params")).collect()
        [Row(SKIP_POSITION_OCCURRENCE_WITH_PARAMS=6)]

        # Skipping position, occurrence, and option - with regexp_parameters and group_num
        >>> df12 = session.create_dataframe([["Hello (World) (Test)", "(\\w+)", "c", 1]], schema=["subject", "pattern", "regexp_parameters", "group_num"])
        >>> df12.select(regexp_instr(col("subject"), col("pattern"), regexp_parameters=col("regexp_parameters"), group_num=col("group_num")).alias("skip_to_params_and_group")).collect()
        [Row(SKIP_TO_PARAMS_AND_GROUP=1)]
    """
    if position is None:
        position = lit(1)
    if occurrence is None:
        occurrence = lit(1)
    if option is None:
        option = lit(0)
    if regexp_parameters is None:
        regexp_parameters = lit("c")
    args = [
        _to_col_if_str(subject, "regexp_instr"),
        _to_col_if_str(pattern, "regexp_instr"),
        _to_col_if_str(position, "regexp_instr"),
        _to_col_if_str(occurrence, "regexp_instr"),
        _to_col_if_str(option, "regexp_instr"),
        _to_col_if_str(regexp_parameters, "regexp_instr"),
    ]

    if group_num is not None:
        args.append(_to_col_if_str(group_num, "regexp_instr"))

    return builtin("regexp_instr", _emit_ast=_emit_ast)(*args)


@publicapi
def regexp_like(
    subject: ColumnOrName,
    pattern: ColumnOrName,
    parameters: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns true if the subject matches the specified pattern. Both inputs must be text expressions.

    Args:
        subject (ColumnOrName): A string expression to be matched against the pattern.
        pattern (ColumnOrName): A string literal that will be used as a regular expression pattern.
        parameters (ColumnOrName, optional): A string literal that specifies the parameters for the regular expression, defaults: c.
        Supported values:
            - `c`: Case-sensitive matching
            - `i`: Case-insensitive matching
            - `m`: Multi-line mode
            - `e`: Extract submatches
            - `s`: Single-line mode (POSIX wildcard character `.` matches `\\n`)
    Returns:
        Column: A boolean value indicating whether the subject matches the pattern.

    Examples::
        >>> from snowflake.snowpark.functions import  col, lit
        >>> df = session.create_dataframe([
        ...     ('Sacramento',),
        ...     ('San Francisco',),
        ...     ('San Jose',),
        ...     ('New York',),
        ...     (None,)
        ... ], schema=['city'])
        >>> df.where(regexp_like(col('city'), lit('San.*'))).collect()
        [Row(CITY='San Francisco'), Row(CITY='San Jose')]

        >>> df.where(regexp_like(col('city'), lit('SAN.*'), lit('i'))).collect()
        [Row(CITY='San Francisco'), Row(CITY='San Jose')]
    """
    subject_col = _to_col_if_str(subject, "regexp_like")
    pattern_col = _to_col_if_str(pattern, "regexp_like")

    if parameters is None:
        return builtin("regexp_like", _emit_ast=_emit_ast)(subject_col, pattern_col)
    else:
        parameters_col = _to_col_if_str(parameters, "regexp_like")
        return builtin("regexp_like", _emit_ast=_emit_ast)(
            subject_col, pattern_col, parameters_col
        )


@publicapi
def regexp_substr(
    subject: ColumnOrName,
    pattern: ColumnOrName,
    position: ColumnOrName = None,
    occurrence: ColumnOrName = None,
    regex_parameters: ColumnOrName = None,
    group_num: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns the portion of the subject that matches the regular expression pattern.

    Args:
        subject (ColumnOrName): The string to search for matches.
        pattern (ColumnOrName): The regular expression pattern to match.
        position (ColumnOrName, optional): The position in the string to start searching from (1-based). Defaults to 1.
        occurrence (ColumnOrName, optional): Which occurrence of the pattern to return. Defaults to 1.
        regex_parameters (ColumnOrName, optional): String of one or more characters that specifies the parameters for the regular expression. Default is 'c' (case-sensitive).
        Supported values:
            - `c`: Case-sensitive matching
            - `i`: Case-insensitive matching
            - `m`: Multi-line mode
            - `e`: Extract submatches
            - `s`: Single-line mode (POSIX wildcard character `.` matches `\\n`)
        group_num (ColumnOrName, optional): The group number in the regular expression to extract. Defaults to None, which extracts the entire match.

    Returns:
        Column: The substring that matches the pattern, or None if no match is found.

    Examples::
        # Basic usage - only subject and pattern
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([["nevermore1, nevermore2, nevermore3.", "nevermore\\d"]], schema=["subject", "pattern"])
        >>> df.select(regexp_substr(col("subject"), col("pattern")).alias("basic_match")).collect()
        [Row(BASIC_MATCH='nevermore1')]

        # With position parameter
        >>> df2 = session.create_dataframe([["Hello world", "world", 7]], schema=["subject", "pattern", "position"])
        >>> df2.select(regexp_substr(col("subject"), col("pattern"), col("position")).alias("position_match")).collect()
        [Row(POSITION_MATCH='world')]

        # With position and occurrence parameters
        >>> df3 = session.create_dataframe([["nevermore1, nevermore2, nevermore3.", "nevermore\\d", 1, 2]], schema=["subject", "pattern", "position", "occurrence"])
        >>> df3.select(regexp_substr(col("subject"), col("pattern"), col("position"), col("occurrence")).alias("second_occurrence")).collect()
        [Row(SECOND_OCCURRENCE='nevermore2')]

        # With position, occurrence, and regex_parameters
        >>> df5 = session.create_dataframe([["Hello world", "hello", 1, 1, "i"]], schema=["subject", "pattern", "position", "occurrence", "regex_parameters"])
        >>> df5.select(regexp_substr(col("subject"), col("pattern"), col("position"), col("occurrence"), col("regex_parameters")).alias("case_insensitive")).collect()
        [Row(CASE_INSENSITIVE='Hello')]

        # With all parameters including group_num
        >>> df6 = session.create_dataframe([["Hello (World) (Test)", "(\\w+)", 1, 1, "c", 1]], schema=["subject", "pattern", "position", "occurrence", "regex_parameters", "group_num"])
        >>> df6.select(regexp_substr(col("subject"), col("pattern"), col("position"), col("occurrence"), col("regex_parameters"), col("group_num")).alias("first_group")).collect()
        [Row(FIRST_GROUP='Hello')]

        # Skipping position - with occurrence only
        >>> df7 = session.create_dataframe([["nevermore1, nevermore2, nevermore3.", "nevermore\\d", "2"]], schema=["subject", "pattern", "occurrence"])
        >>> df7.select(regexp_substr(col("subject"), col("pattern"), occurrence=col("occurrence")).alias("skip_position")).collect()
        [Row(SKIP_POSITION='nevermore2')]

        # Skipping position, occurrence - with regex_parameters only
        >>> df9 = session.create_dataframe([["Hello World", "hello", "i"]], schema=["subject", "pattern", "regex_parameters"])
        >>> df9.select(regexp_substr(col("subject"), col("pattern"), regex_parameters=col("regex_parameters")).alias("skip_to_regexp_params")).collect()
        [Row(SKIP_TO_REGEXP_PARAMS='Hello')]

        # Skipping position, occurrence, and regex_parameters - with group_num only
        >>> df10 = session.create_dataframe([["Hello (world) (Test)", "(\\w+)", 1]], schema=["subject", "pattern", "group_num"])
        >>> df10.select(regexp_substr(col("subject"), col("pattern"), group_num=col("group_num")).alias("skip_to_group_num")).collect()
        [Row(SKIP_TO_GROUP_NUM='Hello')]

        # Skipping position, occurrence - with regex_parameters and group_num
        >>> df12 = session.create_dataframe([["Hello (World) (Test)", "(\\w+)", "c", 1]], schema=["subject", "pattern", "regex_parameters", "group_num"])
        >>> df12.select(regexp_substr(col("subject"), col("pattern"), regex_parameters=col("regex_parameters"), group_num=col("group_num")).alias("skip_to_params_and_group")).collect()
        [Row(SKIP_TO_PARAMS_AND_GROUP='Hello')]
    """

    if position is None:
        position = lit(1)
    if occurrence is None:
        occurrence = lit(1)
    if regex_parameters is None:
        regex_parameters = lit("c")

    args = [
        _to_col_if_str(subject, "regexp_substr"),
        _to_col_if_str(pattern, "regexp_substr"),
        _to_col_if_str(position, "regexp_substr"),
        _to_col_if_str(occurrence, "regexp_substr"),
        _to_col_if_str(regex_parameters, "regexp_substr"),
    ]

    if group_num is not None:
        args.append(_to_col_if_str(group_num, "regexp_substr"))

    return builtin("regexp_substr", _emit_ast=_emit_ast)(*args)


@publicapi
def regexp_substr_all(
    subject: ColumnOrName,
    pattern: ColumnOrName,
    position: ColumnOrName = None,
    occurrence: ColumnOrName = None,
    regex_parameters: ColumnOrName = None,
    group_num: ColumnOrName = None,
    _emit_ast: bool = True,
) -> Column:
    """
    Returns all substrings that match a regular expression within a string.

    Args:
        subject (ColumnOrName): The string to search for matches.
        pattern (ColumnOrName): The regular expression pattern to match.
        position (ColumnOrName, optional): The position in the string to start searching from (1-based). Defaults to 1.
        occurrence (ColumnOrName, optional): Which occurrence of the pattern to return.
        regex_parameters (ColumnOrName, optional): String of one or more characters that specifies the parameters for the regular expression. Default is 'c' (case-sensitive).
        Supported values:
            - `c`: Case-sensitive matching
            - `i`: Case-insensitive matching
            - `m`: Multi-line mode
            - `e`: Extract submatches
            - `s`: Single-line mode (POSIX wildcard character `.` matches `\\n`)
        group_num (ColumnOrName, optional): The group number in the regular expression to extract. Defaults to None, which extracts the entire match.

    Returns:
        Column: An array containing all matching substrings.

    Examples::
        >>> from snowflake.snowpark.functions import col, lit
        >>> df = session.create_dataframe([['a1_a2a3_a4A5a6']], schema=["subject"])
        >>> df.select(regexp_substr_all(col("subject"), lit('a[[:digit:]]')).alias("result")).collect()
        [Row(RESULT='[\\n  "a1",\\n  "a2",\\n  "a3",\\n  "a4",\\n  "a6"\\n]')]

        >>> df.select(regexp_substr_all(col("subject"), lit('a[[:digit:]]'), lit(2)).alias("result")).collect()
        [Row(RESULT='[\\n  "a2",\\n  "a3",\\n  "a4",\\n  "a6"\\n]')]

        >>> df.select(regexp_substr_all(col("subject"), lit('a[[:digit:]]'), lit(1), lit(3)).alias("result")).collect()
        [Row(RESULT='[\\n  "a3",\\n  "a4",\\n  "a6"\\n]')]

        >>> df.select(regexp_substr_all(col("subject"), lit('a[[:digit:]]'), lit(1), lit(1), lit('i')).alias("result")).collect()
        [Row(RESULT='[\\n  "a1",\\n  "a2",\\n  "a3",\\n  "a4",\\n  "A5",\\n  "a6"\\n]')]

        >>> df.select(regexp_substr_all(col("subject"), lit('(a)([[:digit:]])'), lit(1), lit(1), lit('ie'), lit(1)).alias("result")).collect()
        [Row(RESULT='[\\n  "a",\\n  "a",\\n  "a",\\n  "a",\\n  "A",\\n  "a"\\n]')]

        >>> df.select(regexp_substr_all(col("subject"), lit('b')).alias("result")).collect()
        [Row(RESULT='[]')]
    """
    if position is None:
        position = lit(1)
    if occurrence is None:
        occurrence = lit(1)
    if regex_parameters is None:
        regex_parameters = lit("c")

    args = [
        _to_col_if_str(subject, "regexp_substr_all"),
        _to_col_if_str(pattern, "regexp_substr_all"),
        _to_col_if_str(position, "regexp_substr_all"),
        _to_col_if_str(occurrence, "regexp_substr_all"),
        _to_col_if_str(regex_parameters, "regexp_substr_all"),
    ]

    if group_num is not None:
        args.append(_to_col_if_str(group_num, "regexp_substr_all"))

    return builtin("regexp_substr_all", _emit_ast=_emit_ast)(*args)


@publicapi
def rtrimmed_length(string_expr: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns the length of the input string after removing trailing whitespace characters.

    Args:
        string_expr (ColumnOrName): The string expression to calculate the right-trimmed length for.

    Returns:
        Column: The length of the string after removing trailing whitespace.

    Examples::
        >>> df = session.create_dataframe([" ABCD ", "hello world   ", "   test", "no_spaces", ""], schema=["a"])
        >>> df.select(rtrimmed_length(df["a"]).alias("result")).collect()
        [Row(RESULT=5), Row(RESULT=11), Row(RESULT=7), Row(RESULT=9), Row(RESULT=0)]
    """
    c = _to_col_if_str(string_expr, "rtrimmed_length")
    return builtin("rtrimmed_length", _emit_ast=_emit_ast)(c)


@publicapi
def space(n: ColumnOrName, _emit_ast: bool = True) -> Column:
    """
    Returns a string consisting of n space characters.

    Args:
        n (ColumnOrName): The number of space characters to return.

    Returns:
        Column: A string consisting of the specified number of space characters.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([[3], [5], [0]], schema=["n"])
        >>> df.select(space(col("n")).alias("result")).collect()
        [Row(RESULT='   '), Row(RESULT='     '), Row(RESULT='')]
    """
    c = _to_col_if_str(n, "space")
    return builtin("space", _emit_ast=_emit_ast)(c)


@publicapi
def split_part(
    string: ColumnOrName,
    delimiter: ColumnOrName,
    part_number: ColumnOrName,
    _emit_ast: bool = True,
) -> Column:
    """
    Splits a given string at a specified character and returns the requested part.

    Args:
        string (ColumnOrName): The string to be split.
        delimiter (ColumnOrName): The delimiter to split the string on.
        part_number (ColumnOrName): The part number to return (1-based indexing). Negative numbers count from the end.

    Returns:
        Column: The specified part of the split string.

    Examples::
        >>> from snowflake.snowpark.functions import col
        >>> df = session.create_dataframe([
        ...     ("11.22.33", ".", 1),
        ...     ("11.22.33", ".", 2),
        ...     ("11.22.33", ".", 3),
        ...     ("11.22.33", ".", -1),
        ...     ("127.0.0.1", ".", 1),
        ...     ("127.0.0.1", ".", -1),
        ...     ("|a|b|c|", "|", 1),
        ...     ("|a|b|c|", "|", 2),
        ...     ("aaa--bbb-BBB--ccc", "--", 2)
        ... ], schema=["string_col", "delimiter_col", "part_number_col"])
        >>> result = df.select(split_part(col("string_col"), col("delimiter_col"), col("part_number_col")).alias("result"))
        >>> result.collect()
        [Row(RESULT='11'), Row(RESULT='22'), Row(RESULT='33'), Row(RESULT='33'), Row(RESULT='127'), Row(RESULT='1'), Row(RESULT=''), Row(RESULT='a'), Row(RESULT='bbb-BBB')]
    """
    string_col = _to_col_if_str(string, "split_part")
    delimiter_col = _to_col_if_str(delimiter, "split_part")
    part_number_col = _to_col_if_str(part_number, "split_part")
    return builtin("split_part", _emit_ast=_emit_ast)(
        string_col, delimiter_col, part_number_col
    )

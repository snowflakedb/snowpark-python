#
# Copyright (c) 2012-2025 Snowflake Computing Inc. All rights reserved.
#

from typing import AbstractSet, List, Optional

from snowflake.snowpark._internal.analyzer.expression import (
    Expression,
    derive_dependent_columns,
    derive_dependent_columns_with_duplication,
)
from snowflake.snowpark._internal.analyzer.query_plan_analysis_utils import (
    PlanNodeCategory,
)


class MatchRecognizeSymbolColumn(Expression):
    """A column reference qualified with a pattern variable, e.g. ``A."PRICE"``.
    Only valid inside the MEASURES and DEFINE clauses of MATCH_RECOGNIZE."""

    def __init__(self, symbol: str, column_name: str) -> None:
        super().__init__()
        self.symbol = symbol
        self.column_name = column_name

    @property
    def sql(self) -> str:
        return f"{self.symbol}.{self.column_name}"

    @property
    def plan_node_category(self) -> PlanNodeCategory:
        return PlanNodeCategory.COLUMN


class MatchRecognizeFunction(Expression):
    """A function that is only valid inside the MEASURES and DEFINE clauses of
    MATCH_RECOGNIZE: MATCH_NUMBER, MATCH_SEQUENCE_NUMBER, CLASSIFIER, FIRST, LAST, PREV, NEXT.

    ``offset`` is the optional integer second argument of FIRST/LAST/PREV/NEXT.
    """

    def __init__(
        self,
        name: str,
        arguments: Optional[List[Expression]] = None,
        offset: Optional[int] = None,
    ) -> None:
        super().__init__()
        self.name = name
        self.children = list(arguments or [])
        self.offset = offset

    @property
    def pretty_name(self) -> str:
        return self.name

    @property
    def sql(self) -> str:
        args = [c.sql for c in self.children]
        if self.offset is not None:
            args.append(str(self.offset))
        return f"{self.name}({', '.join(args)})"

    def dependent_column_names(self) -> Optional[AbstractSet[str]]:
        return derive_dependent_columns(*self.children)

    def dependent_column_names_with_duplication(self) -> List[str]:
        return derive_dependent_columns_with_duplication(*self.children)

    @property
    def plan_node_category(self) -> PlanNodeCategory:
        return PlanNodeCategory.FUNCTION


class MatchRecognizeSemantics(Expression):
    """``RUNNING <expr>`` or ``FINAL <expr>`` in the MEASURES clause of MATCH_RECOGNIZE."""

    def __init__(self, semantics: str, child: Expression) -> None:
        super().__init__(child)
        self.child: Expression
        self.semantics = semantics

    @property
    def sql(self) -> str:
        return f"{self.semantics} {self.child.sql}"

    def dependent_column_names(self) -> Optional[AbstractSet[str]]:
        return derive_dependent_columns(self.child)

    def dependent_column_names_with_duplication(self) -> List[str]:
        return derive_dependent_columns_with_duplication(self.child)

    @property
    def plan_node_category(self) -> PlanNodeCategory:
        return PlanNodeCategory.OTHERS

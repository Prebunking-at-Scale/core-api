"""The alerts of the frontend's docs/alerts.md: an alert belongs to the person who
created it, is e-mailed to them only, and has conditions combined with OR. Each
condition watches new narratives, new claims, or new claims in one narrative, with the
search's filters."""

from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from litestar.exceptions import HTTPException
from pydantic import BaseModel, Field, computed_field

ConditionType = Literal["new_narrative", "new_claim", "new_claim_in_narrative"]
CONDITION_TYPES: tuple[ConditionType, ...] = ("new_narrative", "new_claim", "new_claim_in_narrative")

NAME_MAX_LENGTH = 120
MAX_CONDITIONS = 20

LIST_FILTERS = ("topic_id", "keyword", "language", "platform", "channel", "entity_id", "spread_pattern")
# Claims are never filtered by their priority score
_CLAIM_FILTERS = ("topic_id", "keyword", "language", "platform", "channel")

# Which filters each type of condition may use (docs/alerts.md, "Filters available
# per type"), as in the frontend's utils/alertRules.ts.
ALLOWED_FILTERS: dict[str, tuple[str, ...]] = {
    "new_narrative": ("topic_id", "keyword", "language", "platform", "channel", "entity_id", "spread_pattern"),
    "new_claim": (*_CLAIM_FILTERS, "entity_id"),
    "new_claim_in_narrative": _CLAIM_FILTERS,
}


class AlertCondition(BaseModel):
    id: UUID
    type: ConditionType
    narrative_id: UUID | None = None
    filters: dict[str, Any] = {}


class AlertRule(BaseModel):
    id: UUID
    name: str
    enabled: bool
    conditions: list[AlertCondition]
    created_at: datetime
    # When it last reported something, for the list
    last_match_at: datetime | None = None


class NarrativeOption(BaseModel):
    id: UUID
    title: str
    # "title" when the text is in the narrative's title, "claims" when only in its claims
    matched_in: Literal["title", "claims"]


class AlertConditionInput(BaseModel):
    type: str
    narrative_id: UUID | None = None
    filters: dict[str, Any] = {}


class AlertRuleInput(BaseModel):
    name: str
    enabled: bool = True
    conditions: list[AlertConditionInput]


class AlertValidationError(HTTPException):
    """422 with the codes of utils/alertRules.ts in `extra.errors`: name_required,
    name_too_long, conditions_required, too_many_conditions, invalid_type,
    narrative_required, narrative_not_allowed, empty_condition, filter_not_allowed,
    invalid_filter."""

    status_code = 422

    def __init__(self, errors: list[str]) -> None:
        super().__init__(detail=errors[0], extra={"errors": errors})


# The daily e-mail ------------------------------------------------------------------


class SharedNarrative(BaseModel):
    """A narrative that appears in the same videos as a reported one."""

    id: UUID
    title: str
    shared_videos: int


class DigestItem(BaseModel):
    id: UUID
    title: str
    conditions: list[int]
    # Where it opens in PAS (relative to the app): a narrative's page, or a claim's video
    # at the moment it is said
    link: str | None = None
    # New narratives only: the others shared together with it, most shared videos first
    shared_with: list[SharedNarrative] = []


class DigestSection(BaseModel):
    items: list[DigestItem] = []
    total: int = 0


class DigestNarrativeGroup(DigestSection):
    narrative_id: UUID
    narrative_title: str


class DigestEntry(BaseModel):
    """One triggered alert: new narratives, new claims in each followed narrative,
    then the other new claims. Every item is listed: the e-mail is the only place
    they appear."""

    alert_id: UUID
    alert_name: str
    narratives: DigestSection = DigestSection()
    in_narratives: list[DigestNarrativeGroup] = []
    claims: DigestSection = DigestSection()

    @property
    def total(self) -> int:
        return self.narratives.total + self.claims.total + sum(g.total for g in self.in_narratives)


# Connected narratives listed under a new narrative (context, not matches)
CONNECTED_NARRATIVES_LIMIT = 5


# The ready-made alert "Narratives arriving in [language]" ------------------------
# docs/location-alerts-decisions.md: an existing narrative, with no claims in the language
# yet, gets its first one since the last check while its spread pattern is early surge.


class ArrivalAlert(BaseModel):
    enabled: bool
    # The language it watches: the person's choice, or else the organisation's
    language: str
    follows_organisation: bool
    organisation_language: str
    last_match_at: datetime | None = None


class ArrivalAlertInput(BaseModel):
    enabled: bool
    # None: the organisation's language, following it if it changes
    language: Annotated[str, Field(pattern=r"^[a-z]{2}$")] | None = None


class ArrivalNarrative(BaseModel):
    id: UUID
    title: str
    link: str
    created_at: datetime
    acceleration: float | None = None


class ArrivalSection(BaseModel):
    language: str
    # Fastest-growing first
    narratives: list[ArrivalNarrative] = []

    @computed_field  # type: ignore[prop-decorator]
    @property
    def total(self) -> int:
        return len(self.narratives)

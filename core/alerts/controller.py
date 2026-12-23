from uuid import UUID

from litestar import Controller, delete, get, post, put
from litestar.di import Provide
from litestar.params import Parameter

from core.alerts.models import (
    AlertRule,
    AlertRuleInput,
    ArrivalAlert,
    ArrivalAlertInput,
    ArrivalSection,
    DigestEntry,
    NarrativeOption,
)
from core.alerts.service import AlertService
from core.auth.models import Organisation, User
from core.response import JSON
from core.uow import ConnectionFactory

_VALIDATION = (
    "422 with detail and extra.errors from: name_required, name_too_long, "
    "conditions_required, too_many_conditions, invalid_type, narrative_required, "
    "narrative_not_allowed, empty_condition, filter_not_allowed, invalid_filter."
)


async def alert_service(connection_factory: ConnectionFactory) -> AlertService:
    return AlertService(connection_factory=connection_factory)


class AlertController(Controller):
    """Alerts (frontend docs/alerts.md): each belongs to the person who created it, who
    is the only one to see it and receive it. Anything that isn't yours is a 404."""

    path = "/alerts"
    tags = ["alerts"]
    dependencies = {"alert_service": Provide(alert_service)}

    @get(path="/", summary="Your alerts, newest first (the order of the panel and of the e-mail)")
    async def list_alerts(
        self, alert_service: AlertService, organisation: Organisation, user: User
    ) -> JSON[list[AlertRule]]:
        return JSON(await alert_service.list_own(organisation.id, user.id))

    @post(path="/", summary="Create an alert; it starts counting now", description=_VALIDATION)
    async def create_alert(
        self, alert_service: AlertService, organisation: Organisation, user: User, data: AlertRuleInput
    ) -> JSON[AlertRule]:
        return JSON(await alert_service.create(organisation.id, user.id, data))

    @get(
        path="/narratives",
        summary="Narratives to follow, by the text (2 characters or more)",
        description=(
            "Those with the text in their title first, then those with it only in one of "
            "their claims (matched_in: title | claims); each newest first; case, accents "
            "and hyphens ignored."
        ),
    )
    async def narratives_matching(
        self,
        alert_service: AlertService,
        organisation: Organisation,
        text: str = "",
        limit: int = Parameter(default=20, ge=1, le=50),
    ) -> JSON[list[NarrativeOption]]:
        return JSON(await alert_service.narratives_matching(text, limit))

    @get(path="/digest-preview", summary="What your next alerts e-mail would contain, so far")
    async def digest_preview(
        self, alert_service: AlertService, organisation: Organisation, user: User
    ) -> JSON[list[DigestEntry]]:
        return JSON(await alert_service.digest_preview(organisation.id, user.id))

    @get(
        path="/arrivals",
        summary='Your ready-made alert "Narratives arriving in [language]"',
        description=(
            "Off until you switch it on. Its language is yours if you chose one, or else "
            "the organisation's (follows_organisation: true), following it if it changes."
        ),
    )
    async def get_arrival_alert(
        self, alert_service: AlertService, organisation: Organisation, user: User
    ) -> JSON[ArrivalAlert]:
        return JSON(await alert_service.get_arrival(organisation.id, user.id))

    @put(
        path="/arrivals",
        summary="Switch your ready-made alert on or off, or change its language",
        description=(
            "language: a two-letter code, or null for the organisation's. Switching it on, "
            "or changing its language, starts checking from now."
        ),
    )
    async def save_arrival_alert(
        self, alert_service: AlertService, organisation: Organisation, user: User, data: ArrivalAlertInput
    ) -> JSON[ArrivalAlert]:
        return JSON(await alert_service.save_arrival(organisation.id, user.id, data))

    @get(
        path="/arrivals/preview",
        summary="What your ready-made alert would report in the next e-mail, so far",
        description="Videos fastest-growing first, each with the narratives it brought into the language.",
    )
    async def arrival_preview(
        self, alert_service: AlertService, organisation: Organisation, user: User
    ) -> JSON[ArrivalSection]:
        return JSON(await alert_service.arrival_preview(organisation.id, user.id))

    @get(path="/{alert_id:uuid}", summary="One of your alerts")
    async def get_alert(
        self, alert_service: AlertService, organisation: Organisation, user: User, alert_id: UUID
    ) -> JSON[AlertRule]:
        return JSON(await alert_service.get_own(organisation.id, user.id, alert_id))

    @put(
        path="/{alert_id:uuid}",
        summary="Replace one of your alerts",
        description="Changing its conditions, or enabling it again, starts counting from now. " + _VALIDATION,
    )
    async def replace_alert(
        self,
        alert_service: AlertService,
        organisation: Organisation,
        user: User,
        alert_id: UUID,
        data: AlertRuleInput,
    ) -> JSON[AlertRule]:
        return JSON(await alert_service.replace(organisation.id, user.id, alert_id, data))

    @delete(path="/{alert_id:uuid}", summary="Delete one of your alerts")
    async def delete_alert(
        self, alert_service: AlertService, organisation: Organisation, user: User, alert_id: UUID
    ) -> None:
        await alert_service.delete(organisation.id, user.id, alert_id)

from datetime import UTC, datetime
from html import escape
from typing import TYPE_CHECKING

import i18n

from core import config
from core.alerts.summary import language_name

if TYPE_CHECKING:
    from core.alerts.models import ArrivalSection, DigestEntry

button_style = (
    "background: #00533D; color: #ffffff; border-radius: 6px; display: block;"
    "margin: 24px auto 0 auto; padding: 12px 24px; font-weight: 600;"
    "text-decoration: none; font-size: 1em;"
)

container_style = (
    "background: #f1f1f1; color: #333; border-radius: 16px; margin: 24px auto; "
    "padding: 24px; max-width: 500px; font-family: Archivo, Arial, ui-sans-serif, "
    "system-ui, sans-serif; font-size: 1.2em; text-align: center;"
)


def invite_message(organisation_name: str, token: str, locale: str) -> tuple[str, str]:
    subject = i18n.t(
        "email.invite.subject",
        locale=locale,
        organisation_name=organisation_name,
    )

    body = f"""
    <div style="{container_style}">
        <h1 style="color: #333;">{subject}</h1>
        <p style="margin: 2em">{i18n.t("email.invite.message", locale=locale, organisation_name=organisation_name)}</p>
        <p style="margin: 2em">{i18n.t("email.invite.description", locale=locale)}</p>
        <p>
            <a href="{config.APP_BASE_URL}/invitation?token={token}" style="{button_style}">
                {i18n.t("email.invite.accept_invite", locale=locale)}
            </a>
        </p>
    <div>
    """

    return subject, body


def password_reset_message(token: str, locale: str) -> tuple[str, str]:
    subject = i18n.t("email.password_reset.subject", locale=locale)

    body = f"""
    <div style="{container_style}">
        <h1 style="color: #333;">{subject}</h1>
        <p style="margin: 2em">{i18n.t("email.password_reset.message", locale=locale)}</p>
        <p style="margin: 2em">{i18n.t("email.password_reset.not_you", locale=locale)}</p>
        <p style="margin: 2em">{i18n.t("email.password_reset.reset_message", locale=locale)}</p>
        <p>
            <a href="{config.APP_BASE_URL}/password-reset?token={token}" style="{button_style}">
                {i18n.t("email.password_reset.reset_link", locale=locale)}
            </a>
        </p>
    <div>
    """

    return subject, body


def magic_link_message(token: str, locale: str) -> tuple[str, str]:
    subject = i18n.t("email.magic_link.subject", locale=locale)
    expiry_minutes = int(config.MAGIC_LINK_TTL.total_seconds() / 60)

    body = f"""
    <div style="{container_style}">
        <h1 style="color: #333;">{subject}</h1>
        <p style="margin: 2em">{i18n.t("email.magic_link.message", locale=locale)}</p>
        <p style="margin: 2em">{i18n.t("email.magic_link.not_you", locale=locale)}</p>
        <p>
            <a href="{config.APP_BASE_URL}/magic-login?token={token}" style="{button_style}">
                {i18n.t("email.magic_link.login_link", locale=locale)}
            </a>
        </p>
        <p style="margin: 2em; font-size: 0.9em; color: #666;">
            {i18n.t("email.magic_link.expires", locale=locale, minutes=expiry_minutes)}
        </p>
    <div>
    """

    return subject, body


def _plural(n: int, one: str) -> str:
    return f"{n} {one}" if n == 1 else f"{n} {one}s"


def _age(created_at: datetime, now: datetime) -> str:
    days = (now - created_at).days
    if days < 1:
        return "less than a day old"
    if days < 14:
        return _plural(days, "day") + " old"
    if days < 60:
        return _plural(days // 7, "week") + " old"
    if days < 730:
        return _plural(days // 30, "month") + " old"
    return _plural(days // 365, "year") + " old"


def arrival_subject(arrivals: "ArrivalSection") -> str:
    return f"{_plural(arrivals.total, 'narrative')} arriving in {language_name(arrivals.language)}"


def arrival_section_html(arrivals: "ArrivalSection") -> str:
    """The ready-made alert, at the top of the e-mail: the narratives arriving in the
    language, each linked to its page, with its age."""
    now = datetime.now(UTC).replace(tzinfo=None)
    out = (
        '<h2 style="margin: 0; padding-bottom: 0.3em; border-bottom: 2px solid #00533D; '
        f'color: #1F2937; font-size: 1.25em;">Narratives arriving in {escape(language_name(arrivals.language))}</h2>'
        '<ul style="margin: 0.6em 0 0.2em 0; padding-left: 1.4em; color: #1F2937;">'
    )
    for n in arrivals.narratives:
        out += (
            f'<li style="margin: 0.25em 0; line-height: 1.4;">'
            f'<a href="{escape(config.APP_BASE_URL + n.link)}" style="color: #1F2937; text-decoration: underline;">'
            f"<strong>{escape(n.title)}</strong></a> "
            f'<span style="color: #6B7280;">&middot; {escape(_age(n.created_at, now))}</span></li>'
        )
    out += "</ul>"
    return f'<div style="background: white; border-radius: 8px; margin: 1em 0; padding: 1em 1.2em;">{out}</div>'


def alert_digest_message(
    entries: "list[DigestEntry]", summaries: dict, arrivals: "ArrivalSection | None" = None
) -> tuple[str, str]:
    """The daily alerts e-mail (frontend docs/alerts.md, "Daily digest"), in English:
    per triggered alert, new narratives, new claims in each followed narrative, then
    new claims; each title in bold with the conditions it met, 5 per section.
    `summaries[alert_id]` holds each condition's summary, by position."""
    from core.alerts.models import DigestSection

    count = len(entries)
    subjects = [arrival_subject(arrivals)] if arrivals and arrivals.total else []
    if count:
        subjects.append(f"{count} alert triggered" if count == 1 else f"{count} alerts triggered")
    subject = " · ".join(subjects)
    section_title = "margin: 1.2em 0 0.3em 0; font-size: 1em; color: #1F2937;"
    item_style = "margin: 0.25em 0; color: #1F2937; line-height: 1.4;"

    def title_html(item) -> str:
        title = f"<strong>{escape(item.title)}</strong>"
        if not item.link:
            return title
        return (
            f'<a href="{escape(config.APP_BASE_URL + item.link)}" '
            f'style="color: #1F2937; text-decoration: underline;">{title}</a>'
        )

    def items_html(entry, section: DigestSection, indent: bool = False) -> str:
        out = ""
        for item in section.items:
            met = " or ".join(summaries[entry.alert_id][n - 1] for n in item.conditions)
            out += (
                f'<p style="{item_style}{" padding-left: 1em;" if indent else ""}">'
                f"&bull; {title_html(item)} "
                f'<span style="color: #6B7280;">({escape(met)})</span></p>'
            )
            if item.shared_with:
                out += (
                    '<p style="margin: 0.2em 0 0 1em; color: #6B7280;">Connected narratives:</p>'
                    '<ul style="margin: 0.1em 0 0.4em 0; padding-left: 2.2em; color: #6B7280;">'
                )
                for shared in item.shared_with:
                    videos = "1 shared video" if shared.shared_videos == 1 else f"{shared.shared_videos} shared videos"
                    out += (
                        f'<li style="margin: 0.1em 0;"><a href="{config.APP_BASE_URL}/narratives/{shared.id}" '
                        f'style="color: #374151; text-decoration: underline;">{escape(shared.title)}</a> ({videos})</li>'
                    )
                out += "</ul>"
        return out

    blocks = arrival_section_html(arrivals) if arrivals and arrivals.total else ""
    for entry in entries:
        block = (
            '<h2 style="margin: 0; padding-bottom: 0.3em; border-bottom: 2px solid #00533D; '
            f'color: #1F2937; font-size: 1.25em;">Alert: {escape(entry.alert_name)}</h2>'
        )
        if entry.narratives.total:
            block += f'<h3 style="{section_title}">New narratives</h3>' + items_html(entry, entry.narratives)
        if entry.in_narratives:
            block += f'<h3 style="{section_title}">New claims in selected narratives</h3>'
            for group in entry.in_narratives:
                block += (
                    f'<p style="margin: 0.5em 0 0.2em 0; color: #374151;">In &ldquo;{escape(group.narrative_title)}&rdquo;</p>'
                    + items_html(entry, group, indent=True)
                )
        if entry.claims.total:
            block += f'<h3 style="{section_title}">New claims</h3>' + items_html(entry, entry.claims)
        blocks += f'<div style="background: white; border-radius: 8px; margin: 1em 0; padding: 1em 1.2em;">{block}</div>'

    # What "Connected narratives" means, only when the e-mail lists some
    connected_note = ""
    if any(item.shared_with for entry in entries for item in entry.narratives.items):
        connected_note = (
            '<p style="margin: 1.5em 0 0 0; color: #6B7280; font-size: 0.85em; line-height: 1.4;">'
            "Connected narratives are shared in the same videos, meaning that the two narratives are often "
            "expressed together. If a new narrative matched your filters, you can expect connected narratives "
            "to follow soon.</p>"
        )

    body = f"""
    <div style="{container_style} max-width: 640px; text-align: left; font-size: 1em;">
        {blocks}
        {connected_note}
        <p style="margin: 1.5em 0 0 0; color: #999; font-size: 0.85em; text-align: center;">
            <a href="{config.APP_BASE_URL}/alerts" style="color: #999;">Manage your alerts</a>
        </p>
    </div>
    """
    return subject, body
